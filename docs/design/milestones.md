# Design: Milestones — Storage, Scheduling, Visibility, and Shared Client Contract

Design for [docs/spec/tasks.md](../spec/tasks.md#milestones) (`ants-nu3.1` landed at `8318695e`; removal target,
evidence, disarm, and watch rulings `ants-nu3.3.2` landed in PR #213 at `8095ec97e060661180e4799d6bc3bf1c5ab6b3d9`) and
[docs/spec/clients.md](../spec/clients.md#a-feature-lands-with-its-surfaces) (`ants-nu3`, `ants-nu3.2`, reconciled in
`ants-nu3.3.3`; baseline `origin/main` at `8095ec97e060661180e4799d6bc3bf1c5ab6b3d9`, including `ants-du1` / PR #193
`ae459d1c`). Web consumer reconciliation `ants-6lu` addresses `web-l2j` / `web-l2j.1` G1–G6 against `f5f4a411`,
`8318695e`, `ants-web 74e7ebab`, and the `ants-nu3.3.3` removal design (PR #295, `39385bde`). Serves consumer reviews
`hub-m77` (Anthub board use) and `web-l2j` / `ants-6lu` (Ants Web use), reconciliation `ants-nu3.3`, and implementation
tasks `ants-nu3.4` through `ants-nu3.16` (including `ants-nu3.8.1`, `ants-nu3.8.2`, `ants-nu3.9.1`) and `web-3g7`.

---

## 1. Problem and Invariants

At `8318695e`, the task board dispatches every ready task on a board strictly by `(priority, created_at, id)`
(`crates/ants-proto/src/tasks/ready.rs:65-67`, `request.rs:306-311`). Leads and humans cannot focus a board — or a
coordinated set of boards — on one release, migration, or initiative without manually deferring or reprioritizing
individual tasks. Five structural boundaries in the codebase constrain how milestones must be built:

| # | Baseline fact at `8318695e` | Code anchor | Architectural constraint |
|---|---|---|---|
| 1 | `BOARDS_BUCKET` is human-only write | `crates/ants-proto/src/permissions/tests/tasks.rs:51`, `permissions/human.rs:111` | Board leads (`Role::Ant`) cannot write `BOARDS_BUCKET`; per-board milestone focus, spillover, and backlog policy must be keeper-written, not stored on `Board`. |
| 2 | Keeper CAS fences on `TASKS_BUCKET` `view.upto` | `crates/ants-daemon/src/tasks/keeper.rs:310-312`, `tasks/view.rs:49` | Cross-stream writes have no atomic CAS in JetStream; storing milestone and focus records in `TASKS_BUCKET` shares one atomic concurrency fence with `AttemptStarted` and `Stalled`. |
| 3 | `View::touched` propagates only 1 hop | `crates/ants-daemon/src/tasks/view.rs:216-232` | A milestone phase, focus, scope, blocker, or dependency edit can reprioritize or hold transitive prerequisites, out-of-scope tasks, and reviews across boards (both edge addition and edge removal). |
| 4 | Clients read task buckets via unfiltered `DIRECT.GET`; `for_web` subscribes to `_INBOX.<human>.>` | `crates/ants-client/src/client/tasks.rs:57-80`, `permissions/web.rs:65, 71`, `permissions/user.rs:265-267` | Unfiltered `$JS.API.DIRECT.GET.KV_ants_tasks` bypasses per-board redaction, and sharing `_INBOX.<human>.taskread` would leak human CLI replies to web sessions. Restricted visibility requires credential-isolated keeper read subjects plus aligned raw-bucket ACL retirement. |
| 5 | `FORGE_STATE_BUCKET` is keeper-only; `ForgePull` ships `merge_sha` and `merge_readiness` (`ForgePull::readiness()`, PR #193 `ae459d1c`), while omitting `base_branch` | `crates/ants-proto/src/permissions/services.rs:255-292`, `forge.rs:436-568`, `forge/event.rs:165-172` | Release-inclusion evidence must evaluate inside the keeper from task logs/links, authorized board targets/containment attestations, candidate verifications, and optional bus-forge state — never calling Anthub or inspecting git — and reconcile disarm re-arms, head changes, pre-`Complete` late PR links, and late merges observed after removal apply. |

This design enforces nine invariants:

1. **Single-stream atomic fence (`TASKS_BUCKET`).** Milestone records (`_m.id.<id>`) and board focus/policy records
   (`_m.focus`) are stored in `TASKS_BUCKET` (`KV_ants_tasks`). Every task mutation, `AttemptStarted`, `Stalled`, focus
   switch, freeze, and scope change shares one JetStream stream sequence (`view.upto`) and one CAS fence. Zero new KV
   buckets are added.
2. **Credential-isolated keeper read boundary (`ants.taskread.*`).** Every client (CLI, `ants chat`, MCP tools, Ants
   Web) reads milestones, readiness, focus-aware `why`, removal previews, and web PR-thread lookups through a read-only
   keeper RPC whose reply subjects isolate human CLI (`_PERSON.<human>.taskread`), web (`_INBOX.<human>.taskread.web`),
   and ant (`_INBOX.<ant>.taskread`) traffic, correlating concurrent same-user requests by echoed `request_id: Uuid`
   under subscribe-before-publish. All redaction happens *before* serialization, and typed outcomes distinguish
   definitive keeper denials from transient transport errors.
3. **No silent displacement, no cross-board compulsion.** Board participation requires explicit acceptance by a lead or
   human of that board. Activating a shared milestone while a participating board focuses on another leaves that board on
   its own focus (`Pending` for the new milestone); switching focus affects only that board.
4. **Live work and fired waits are inviolable.** Activation, focus switches, freeze, scope removal, carryover, and
   completion never cancel a live attempt, never drop a fired wait, and never start an attempt twice.
5. **Readiness and selection stay distinct.** `TaskSet::why` continues to compute pure dependency/lifecycle readiness.
   `MilestonePolicy` computes scheduling eligibility, `dispatch_rank`, and `FocusHold` on top of ready tasks. Held tasks
   do not enter `TASK_QUEUE_BUCKET`, so their assigned/pool stall clocks do not run (`docs/spec/tasks.md:219-222`), and
   the keeper rejects stale `Stalled` requests for held tasks.
6. **Exact multi-hop incremental-to-rebuild equivalence.** `queue::sync` over `View::touched_with_milestones` (covering
   transitive prerequisite symmetric differences AND full board-wide invalidation on phase/focus/policy changes)
   produces the exact same `TASK_QUEUE_BUCKET` entries as `queue::rebuild` at the same `(log_seq, now)`.
7. **Zero Anthub or git dependency (Principle 7).** Ants never makes HTTP/RPC calls to Anthub, never inspects a git
   repository, never auto-reverts commits, never disarms auto-merge itself, and never tags, publishes, or deploys.
   Milestones work identically on colonies with no forge.
8. **Immutable original commitment and audit log.** First activation snapshots `original_commitment` per board and never
   resets it. Every consent, focus, target, scope, exception, containment attestation, candidate, removal, disarm
   observation/accepted-risk/reopen, pre-`Complete` PR watch join, late-merge observation/resolution, and carryover
   transition is appended to the non-expiring log with actor, server timestamp, reason, approval, and decision metadata.
9. **Safe staged rollout.** Activation remains unavailable (`TaskRefusal::NotYetEnabled`) through `ants-nu3.8` and
   `ants-nu3.9.1`, and is enabled only in `ants-nu3.9` once both queue recovery and authoritative `AttemptStarted` /
   `Stalled` validation have landed. Unfocused boards keep 100% identical behavior. As built, `ants-nu3.9` enabled it
   and removed the refusal.

---

## 2. Storage Layout, Identity, and Crash-Safe Replay

### 2.1 Stable Milestone Identity

```rust
/// Stable colony-wide milestone identity: `ms-<base>`, where `<base>` is 3-16 of `a-z` and `0-9`,
/// deterministically allotted from `TaskRequest::id` (identical to `keeper::allot` for `TaskId`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct MilestoneId(String); // e.g. "ms-k4p"
```

- **Human-readable name vs stable ID:** `Milestone::name` is a 1–200 char display title (`check_title`, e.g. `"Sign-up on
  the host"`). `MilestoneId` (`ms-<base>`) is immutable from creation and never embeds a board prefix or release version,
  so a single-board milestone can invite other boards later and release versions can change without breaking references.
- **Per-board `--release-version`:** Optional `Option<String>` (1–64 printable non-control chars, trimmed, no whitespace)
  stored *per participating board* in `BoardParticipation::release_version`. A milestone with at least one participating
  board carrying `release_version: Some(_)` takes the **release lifecycle path** (`Planning -> Active -> FeatureFreeze ->
  ReleaseCandidate -> Complete`); a milestone with `None` on every board takes the **non-release path** (`Planning ->
  Active -> Complete`). Setting `--release-version` never tags, publishes, or deploys.

### 2.2 Key Namespaces in `TASKS_BUCKET` (`KV_ants_tasks`)

`BoardPrefix` requires its first byte to be ASCII `a-z` (`crates/ants-proto/src/tasks.rs:74-78`), so no `TaskId::key()`
can ever begin with `_`. We reserve two disjoint underscore-prefixed namespaces in `TASKS_BUCKET`:

| Key pattern | Record type | Cardinality | Audit history |
|---|---|---|---|
| `<board>.<base>[.<child>...]` | `TaskRecord { event: TaskEvent, task: Task }` | 1 key per task (unchanged) | All messages on key |
| `_m.id.<milestone_id>` | `MilestoneRecord { event: MilestoneEvent, milestone: Milestone, pending: Vec<Pending { origin_seq, ops: Vec<PendingOp> }> }` (oldest first) | 1 key per milestone | All messages on key (append-only, no expiry) |
| `_m.focus` | `FocusRecord { event: FocusEvent, table: FocusTable }` | 1 key per colony (~2–8 KiB for 50 boards) | All messages on key (append-only, no expiry) |

**Compatibility with existing bucket filters:**
- `Client::board_tasks(&board)` queries `{board}.>` (`[a-z]...`) — skips `_m.>` automatically.
- `Client::task(&id)` queries `{id.key()}` (`[a-z]...`) — skips `_m.>` automatically.
- `View::start` (`tasks/view.rs:88`) calls `tasks.lasts(">")` and dispatches by key prefix:
  - `_m.focus` -> `FocusRecord`
  - `_m.id.<id>` -> `MilestoneRecord`
  - otherwise -> `TaskRecord` (unchanged)
- Every record is stored as `(event, state_after)` with `event.request: Option<Uuid>` and `event.by: UserId`, so
  `View::start` loads all tasks, milestones, and board focus policies in one `lasts(">")` pass plus the
  `REMEMBERED + SKEW` request-dedup window (`view.rs:81-118`) without full-log replay.
- **Full replay equivalence:** Folding every message of `_m.id.<id>` with `Milestone::fold` reproduces the exact same
  `Milestone` snapshot and audit timeline as the key's last record; folding `_m.focus` reproduces `FocusTable`.
- **Single source of truth for scope membership:** Task-to-milestone membership lives **exclusively** in
  `Milestone::scope: BTreeMap<TaskId, ScopeEntry>` (not duplicated on `Task`). `View` maintains an in-memory reverse
  index `task_milestone: HashMap<TaskId, MilestoneId>` rebuilt on `start`/`catch_up`.

### 2.3 Multi-Key Atomicity, Durable Pending Ops, and Crash Recovery (`reconcile_pending`)

Most milestone operations mutate a single key (`_m.id.<id>` or `_m.focus`) in one `TASKS_BUCKET` CAS append. Six
operations span multiple keys, and EVERY one declares an explicit durable `PendingOp` on its primary record, in a
`Pending { origin_seq, ops }` naming the record's own stream sequence. Once every op of the oldest `Pending` is made,
`reconcile_pending` appends `MilestoneChange::Settled { origin_seq, created_tasks, skipped, late_merge }` to
`_m.id.<M>`, an explicit audit event whose record drops that `Pending`:

| Operation | Primary append (atomic CAS on `view.upto`) | Durable `PendingOp` & idempotent `reconcile_pending` step | Crash-safety guarantee |
|---|---|---|---|
| **Activate shared milestone** | `_m.id.<M>`: `phase = Active`, `original_commitment` frozen, `pending: [Pending { origin_seq, ops: [PendingOp::AutoFocus { boards }] }]` | Appends `_m.focus` setting `active_focus = Some(M)` ONLY for boards in `boards` still accepted on a live `M` whose current `active_focus.is_none()` (never displacing another focus!), then appends `Settled`. | Crash after primary append finishes `_m.focus` on restart before any next request or queue sync. |
| **Board `Leave` or Milestone `Complete` focus clearing** | `_m.id.<M>`: sets board `Left` (or milestone `Complete`), removes board's scoped tasks if `Leave`, adds `PendingOp::ClearFocus { boards }` (`[board]` for `Leave`, all `Accepted` boards for `Complete`) | Appends `_m.focus` clearing `active_focus -> None` ONLY for boards in `boards` whose `active_focus == Some(M)`, then appends `Settled`. | A departed board or completed milestone can never remain stranded as `active_focus` after a crash. |
| **Carry over (`M1 -> M2`)** | `_m.id.<M1>`: moves `tasks` from `scope` to `carried_over` (`to = Some(M2)`), adds `PendingOp::CarryIn { to: M2, tasks }` | Appends `MilestoneChange::CarriedOverIn { from: M1, origin_seq, tasks }` to `_m.id.<M2>` (idempotent by `(M1, origin_seq)` recorded in `M2.applied_origins`), then appends `Settled` to `_m.id.<M1>`. | No task can appear in both `M1` and `M2`, nor disappear between them. |
| **Remove with `CreateRevert` / `CreateDisable`** (and a late merge's follow-ups) | `_m.id.<M>`: pre-allots every follow-up `TaskId` against `view` **before commit** (`!view.taken(&id)`: neither held by a key nor reserved by any pending `CreateFollowUps`, and distinct in batch), embeds `FollowUpSpec { id, draft }` (a `draft` may name any board, `§7.1` G4) in `PendingOp::CreateFollowUps { follow_ups, late_merge }` | For each `spec`: if `view.holds(&spec.id)`, counts it created. Else appends `TaskChange::Created` under `spec.id`, by the keeper. A draft the log refuses (`Task::apply` or `TaskSet::check_write`, such as a dependency on a missing task) is not created: it goes to `Settled.skipped: Vec<SkippedFollowUp { id, refusal }>`. Then appends `Settled { created_tasks, skipped, late_merge }`. No unrelated task can claim a reserved `id`: task allotment treats ids reserved by a pending `CreateFollowUps` as taken (`View::taken`), and `reconcile_pending` runs after every `catch_up` that precedes a `decide()`, a lost CAS's retry included (barrier rule 1). | Zero ID collision with unrelated work; replay or crash mid-batch creates each follow-up task exactly once; a refused follow-up is recorded and answered, never silently dropped. |
| **Close task `D` as duplicate of `O`** (`ants-nu3.8.2` + `.8`) | `<D.key()>`: `TaskChange::Closed { resolution: Done, duplicate_of: Some(O), .. }` **only after a two-stage in-memory preflight dry-run**: **(1) Intended wait-graph cycle check BEFORE coalescing:** every explicit `Blocks(D)` dependent `X` requires `X waits_for O` and every open parent `P ∈ D.parents()` (both dotted `D.id.parent()` AND explicit `DepKind::ParentChild`, matching `tasks.rs:1004-1012`) requires `P waits_for O` (unless `P == O` or `P ∈ O.parents()`). Because `ParentChild` points opposite to `Blocks` (`tasks.rs:369-373`), if `X` already has `ParentChild(O)` or `O` is an ancestor of `X`, `O` waits for `X` while `X` must wait for `O` → **refuse immediately as `TaskRefusal::Cycle`** (never coalesce `Blocks(O)` into `ParentChild(O)`!). **(2) Coalescing & schema dry-run:** coalesce only same-direction `Blocks(O)`, upgrade existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)` (`tasks.rs:1283-1296`), verify `deps.len() <= MAX_TASK_DEPS (64)` via `Task::check()` on every target `X` and `P`, and validate milestone transfer/freeze/approval/preview. Unrepresentable transfers are refused **before** appending `Closed`. The close carries, and its fold copies to durable `Task::pending_duplicate`, `PendingDuplicate { original: O, close_seq, moves: [DuplicateMove { task, change }], milestone: Option<DuplicateMilestoneMove { milestone, read_seq, change }> }`, planned by `plan_duplicate_close` (the moves in order: dependents, then parents) | 1. For each `X` in `explicit_dependents`: applies `TaskChange::DuplicateDepReplaced { from: D, to: O }` which removes `Blocks(D)` and coalesces same-direction `Blocks(O)` (skips if `X == O` or `X` already has `DepKind::Blocks` on `O`; upgrades existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)`; else inserts `Blocks(O)` — never skips for `ParentChild(O)`, which preflight already refused as a cycle!). 2. For each `P` in `parent_blocks_targets` (`D.parents()`, covering both dotted and explicit `ParentChild` parents): skips if `P == O`, `P ∈ O.parents()`, or `P` already has `Blocks(O)`; upgrades existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)`; else appends `Blocks(O)`. 3. Applies the milestone change (`DuplicateResolved`, or `TasksRemoved` of kind `DuplicateClose`) on `_m.id.<M>`, made once `D` has left `M`'s scope, and only while `M` is still at `read_seq`. 4. Clears `pending_duplicate` with `TaskChange::DuplicateSettled { skipped }` on `<D.key()>`. Each move counts as made once the task holds what it makes, so a retry makes none twice; pending duplicates and milestones' pending changes are made oldest first by the sequence of the change that left them. | Preflight prevents any cycle or unrepresentable follow-up from ever entering `reconcile_pending`; crash after the 1st write resumes deterministically before any next request. As defense in depth, a single item the log refuses at reconcile time is not made but recorded with its refusal on the `DuplicateSettled` record (`skipped`, as `Settled.skipped` records a refused follow-up task) and answered to the requester (answering it: ants-py4), for repair or a human to act on, rather than blocking unrelated keeper operations. |
| **PR linked to a previously removed task (`TaskChange::Linked { link: Link::PullRequest }`)** (`ants-nu3.8` + `.8.1`) | `<T.key()>`: appends `TaskChange::Linked` at stream seq `link_seq`. Consulting in-memory reverse index `removed_exposures[&T]`, for every milestone `M` with `M.phase != Complete` holding a `RemovalExposure` for `T` where canonical `pr_url` is not yet watched, embeds durable `Task::pending_removal_watches: Vec<PendingRemovalWatch { milestone, removal_seq, pr_url, link_seq, merged }>` on `<T.key()>`. Milestones already `Complete` (`completed_seq.is_some()`) receive **no** entry (`docs/spec/tasks.md:269-270`). | For each `PendingRemovalWatch`: appends idempotent `MilestoneEvent::RemovalPrWatchAdded { removal_seq, task: T, pr_url, origin: LinkedBeforeComplete, link_seq, merged, at }` to `_m.id.<M>` (opening `DisarmStatus::Pending { trigger: LateLinkedPr }` if `exposure.request_exclusion && merged.is_none()`, or immediately recording `RemovalLateMergeObserved` if `merged.is_some()`), then clears `pending_removal_watches` on `<T.key()>`. | Because `reconcile_pending()` runs before `MilestoneOp::Complete`, `decide()`, and `answer_read()`, every PR linked before `Complete` joins `M`'s watch even across a keeper crash mid-link, and any PR linked at `seq >= M.completed_seq` never joins `M`. |

**Reconciliation Barrier & Retry-After-Partial-Reconciliation Rule:**
1. Every keeper entry point — `Keeper::answer` (`taskadm`), `Keeper::answer_read` (`taskread`), `Keeper::repair`, and
   `Keeper::sign` — runs `catch_up(&mut view)` followed immediately by `reconcile_pending(&mut view)` **before**
   checking `view.stored(&request.id, &request.by)`, running `decide()`, projecting reads, or calling `queue::sync`;
   and again after every `catch_up` that precedes a `decide()`, as in the retry loop after a lost CAS, since the write
   that won may be a change with ops pending.
2. A client receives `TaskOutcome::*Applied` **only after** both the primary append and all of its `reconcile_pending`
   writes are durably stored in `TASKS_BUCKET`. One reconciliation makes at most `RECONCILE_WRITES` (256) writes;
   reaching the cap with ops still pending, it fails: the keeper neither decides nor answers, the requester repeats
   the request, and the next entry point settles on.
3. **Retry after partial reconciliation:** If Keeper 1 appends `_m.id.<M>` (carrying `request = R` and a `Pending`),
   creates 1 of 2 follow-up tasks, and crashes before replying, the client repeats request `R` (same `request.id`) to
   Keeper 2:
   - Keeper 2 calls `catch_up(&mut view)` → sees the `Pending` on `_m.id.<M>`.
   - Keeper 2 runs `reconcile_pending(&mut view)` **first**, creating follow-up task 2 and appending
     `Settled { origin_seq, created_tasks: [t1, t2], skipped }`. The `Settled` record carries no `request`: the view
     links it by `origin_seq` to the `Stored` entry of the record at that sequence, `R`'s, and keeps its
     `created_tasks` and `skipped` there.
   - Keeper 2 then hits `view.stored(&R.id, &R.by)` and returns the exact `TaskOutcome::MilestoneApplied { milestone: M,
     last, created_tasks: [t1, t2], skipped_follow_ups, outstanding_disarms }`.

---

## 3. Lifecycle, Participation, Focus, and Authorization

### 3.1 State Machine and Invariants

```text
Release path (any participating board has release_version = Some(_)):
  Planning ──activate──► Active ──freeze──► FeatureFreeze ──first candidate──► ReleaseCandidate ──complete──► Complete
                                                │                                      │
                                                └────(candidate stays in freeze)───────┘

Non-release path (all participating boards have release_version = None):
  Planning ──activate──► Active ─────────────────────────────────────────────────────────────────complete──► Complete
```

- **Participation states (`BoardParticipationState`):** `Invited`, `Accepted`, `Declined`, `Left`.
  - Creator's board starts `Accepted` with creator (if lead) or board's lead/human recorded as `local_owner`.
  - Invited boards start `Invited`; no task of an `Invited`, `Declined`, or `Left` board may be scoped into the
    milestone, marked as a blocker, or prioritized by it.
  - **Conflict on activation (`One focus per board`):** When a milestone activates, each `Accepted` board with
    `active_focus == None` switches to it via `PendingOp::AutoFocus`; each `Accepted` board already focusing on another
    milestone `M_other` keeps `M_other` and displays the new milestone as `FocusStatus::Pending`. Its dispatch remains
    governed solely by `M_other` until its lead/human explicitly switches focus.
  - **Switching focus (`FocusOp::SetFocus`):** Changes `active_focus` on **that board alone**. Switching away from a
    shared milestone leaves it active on all other boards and leaves its lifecycle phase, `original_commitment`, freeze
    approvals, exceptions, and candidates intact (`docs/spec/tasks.md:148-152`).
  - **Leaving after acceptance (`MilestoneOp::Leave`):** Only a board's lead/human may leave. If the board still has
    scoped tasks in the milestone, `Leave` runs through the exact same **removal rules** (requiring `preview_digest`,
    after-freeze approval, and candidate decision/invalidation if applicable) and sets `PendingOp::ClearFocus { boards: [board] }`
    — never silently dropping tasks or touching live attempts.
  - **Concurrent consent/leave/focus races:** Serialized by `TASKS_BUCKET` `view.upto` CAS. Whichever appends first wins
    `view.upto`; the loser catches up and re-evaluates (`ScopeAdd` on a `Left` board is refused with
    `BoardNotParticipating`; `Activate` sees the board is `Left` and excludes it).
- **Original commitment:** Captured once at the first `Planning -> Active` transition:
  `original_commitment: BTreeMap<BoardPrefix, BTreeSet<TaskId>>`. Never modified by later scope additions, removals,
  carryovers, or focus switches.
- **Freeze & Exceptions:**
  - Transition `Active -> FeatureFreeze` records `frozen_at: DateTime<Utc>` (NATS server clock), `frozen_seq: u64`
    (stream sequence of the freeze record in `TASKS_BUCKET`), `frozen_by`, `reason`.
  - `MilestoneOp::GrantException { task, reason }` / `RevokeException { task, reason }` records explicit per-task freeze
    exceptions with actor, server time, and reason.
  - Under `FeatureFreeze` and `ReleaseCandidate`, new starts narrow to: (a) `TaskKind::Bug` tasks in any
    milestone or none, (b) **all reviews of the milestone's scoped tasks** (ordinary tasks, bugs, epics, decisions), (c) P0 work
    and reviews of P0 work, (d) tasks named in `exceptions` and their reviews, and (e) reviews of attempts started
    before the freeze (`attempt.fence < frozen_seq`). Live attempts and fired waits always continue
    (`docs/spec/tasks.md:170-174, 199`).
- **Board Targets & Release Candidates (`BoardTarget` & `CandidateRecord` per board):**
  - Every `Accepted` board `B` may set its repository and branch target (`BoardParticipation.target: Option<BoardTarget>`)
    with an optional resolved branch tip (`sha`, `as_of`) via `SetBoardTarget` / `RecordBranchTip` (`§6.1`).
  - Only boards with `release_version: Some(_)` record candidates (`version`, 40-hex `commit`, `recorded_by`,
    `recorded_at`, `recorded_seq`). Recording a candidate makes `(version, commit)` board `B`'s active evidence target
    (superseding `B.target`'s branch tip for evidence evaluation while preserving `B.target` metadata).
  - Recording the first candidate on any release board while in `FeatureFreeze` transitions the milestone phase to
    `ReleaseCandidate` (freeze rules remain in effect).
  - History containment (`AttestContainment`, `§6.1`) and candidate content verification (`VerifyCandidate`, carrying
    `verified_tasks: BTreeSet<TaskId>`, `observed_at`, `note` bound to exact `(version, commit)`) are stored and
    projected strictly apart — never conflated into one attestation object (`docs/spec/tasks.md:236-243`).
  - Recording a new candidate immediately clears prior `verified` and `signed_off` on that board (`docs/spec/tasks.md:177-178`).
  - Recording any scope removal, carryover, scope addition, or pre-`Complete` post-apply late-merge observation on a
    board **after** its current candidate was recorded sets `candidate.invalidated = Some(CandidateInvalidation { at,
    by, reason, event_seq })`, marking that board (and the milestone) **not ready** until a rebuilt candidate is
    recorded, verified, and signed off. (A late-merge observation **after `Complete`** leaves the finished milestone's
    candidate record untouched and surfaces a warning beside it; `§6.4` T5.)
- **Completion gates (`MilestoneOp::Complete`):**
  1. Milestone must be in `Active` (non-release path) or `ReleaseCandidate` (release path).
  2. **Zero open tasks remain in scope** across all `Accepted` boards (every unfinished scoped task must first be
     explicitly carried over or removed; tasks closed `Failed` are permitted and listed as `failed_not_delivered` UNLESS
     marked as a blocker — a `Failed` blocker keeps its board not ready until reopened, replaced, or removed).
  3. **Every `Accepted` board is ready** (`BoardReadiness::Ready`, **including `Pending` boards**):
     - Every marked blocker on that board is `TaskState::Done`, has NO open review children, and has NO unlanded result
       PR (`task.unlanded_result().is_none()`).
     - On every board with `release_version: Some(_)`, `candidate` exists, `candidate.invalidated.is_none()`,
       `candidate.verified.is_some()` and `candidate.signed_off.is_some()` for that exact `(version, commit)`, and no
       scope change/carryover/late-merge occurred after `verified`/`signed_off`.
     - Unresolved `LeftToDo` disarms on previously removed tasks do **not** block `Complete` (`docs/spec/tasks.md:266-272,
       279-286`); they remain visible on the completed milestone, their watched PRs remain watched until closed or
       landed, and `ResolveDisarm` remains permitted in `Complete`.
  4. On completion, `_m.id.<M>` records `completed_seq = Some(seq)` (deterministic cutoff: PRs first linked at
     `link_seq >= completed_seq` never join `M`'s removal watch) and `PendingOp::ClearFocus { boards }` clears
     `active_focus` on every board focused on the completed milestone (`active_focus -> None`). Live attempts continue
     untouched.
- **Close as duplicate (`TaskChange::Closed { duplicate_of: Some(original) }`, owned by `ants-nu3.8.2` + `.8`):**
  - Refused if `original == task`, if `original` is itself closed as a duplicate (follow chain or refuse direct loop/self
    per `ants-nu3.8.2` acceptance: resolve duplicate chain to canonical live/non-duplicate target or refuse cycle), if
    `task` has open children (must resolve children first since dotted children cannot be re-parented), or if moving
    `task`'s explicit `Blocks` dependents AND adding `Blocks(original)` to `task`'s open dotted/`ParentChild` parent
    would close a dependency cycle (cycle path redacted for unreadable boards).
  - Milestone transfer rules (`docs/spec/tasks.md:293-302`):
    - If `task` is in milestone `M`:
      - **Case 1:** `original` is in **no milestone** and its board is `Accepted` in `M` → `original` joins `M` in
        `task`'s place (inheriting `is_blocker` if `task` was a blocker). Requires actor to manage `original`'s board
        (else refused).
      - **Case 2:** `original` is **already in `M`** → counted once; if `task` was a blocker, `original` gains
        `is_blocker` (requires actor to manage `original`'s board, else refused).
      - **Case 3:** `original` is in **another milestone** or on a **non-participating board** → `original` stays where
        it is; `task` leaves `M` via the **removal rules**, requiring `removal_preview_digest`, `request_exclusion`,
        post-freeze `approval`, and pinned-candidate `candidate_decision` when applicable (removing its blocker mark
        under that same approval and recording `RemovalExposure` even when `task` has zero linked PRs yet).

### 3.2 Keeper Authorization Matrix (`MilestoneRights`)

Checked exclusively inside the keeper from the authenticated NATS request subject (`Requester::Human`,
`Requester::Ant`, `Requester::Webhook`), `BOARDS_BUCKET`, and `TEAMS_BUCKET` (`TeamDirectory`):

- `manages_board(by, board)` = `by.is_human() || directory.manages(ant, &board.team)` (`tasks/rights.rs:49-55`).
- `is_milestone_owner(by, milestone)` = `manages_board(by, &milestone.owner_board)`.

| Operation | Required authority | Webhook / Web device / Non-lead ant |
|---|---|---|
| Create milestone on `owner_board` | `manages_board(by, owner_board)` | Refused (`NotAllowed`, naming rule) |
| Edit milestone metadata / invite board | `is_milestone_owner(by, M)` | Refused |
| Accept / Decline / Leave / set local owner / set `--release-version` / set board target (`repo`, `branch`, optional resolved tip) or record branch tip for board `B` | `manages_board(by, B)` (and `B` `Accepted` in `M` for target/tip) | Refused |
| Scope add / remove / mark blocker / carryover / exception / containment attestation / candidate record, verify, sign-off for tasks on board `B` | `manages_board(by, B)` (and `B` must be `Accepted` in `M`) | Refused (an ant never scopes its own tasks; another board's lead never scopes `B`'s tasks or attests containment for `B`) |
| Resolve outstanding disarm (`ObservedDisarmed` or `AcceptedRisk`) or resolve late merge (`ResolveLateMerge`) for a removed task on board `B` | `manages_board(by, B)` (permitted in **any** phase, including `Complete`) | Refused (`NotAllowed`, naming rule) |
| Set board `B` focus, spillover, or backlog policy | `manages_board(by, B)` | Refused |
| Activate / Freeze / Complete milestone `M` | `is_milestone_owner(by, M)` | Refused |
| Read milestones / snapshots / removal preview / `why` / `pull_threads` | Any authenticated `ant`, `human`, or `web` on `ants.taskread.*`, filtered by `ReadScope` | Allowed read-only (redacted per `ReadScope`); webhooks have no `taskread` right |

Every refusal names the exact rule violated and NEVER reveals details of unreadable boards or tasks.

---

## 4. Scheduling Policy, Transitive Queue Sync, and Concurrency Fence

The board blockers and lead digest report focus-held work from the same `MilestonePolicy` decision as scheduling;
reporting never writes scope or changes dispatch. An incomplete global policy or task read preserves all previously
reported focus pairs, even when a held task belongs to another board. The digest identity includes each relationship
of a pair, so a live task wait added or fired refreshes an existing discovery or dependency report.

### 4.1 Shared Pure Policy (`ants-proto::tasks::milestone::policy`)

All three consumers — keeper (`queue::due` & `decide`), daemon (`dispatch::next`), and clients (`ants-client` `why`
rendering) — call the exact same pure I/O-free function in `ants-proto`:

```rust
/// Dispatch rank for ready non-live tasks (lower sorts earlier in `due_order`).
/// Serializes on JSON read surfaces as snake_case strings (`"p0"`, `"blocker_or_prereq"`, ...);
/// `TaskDue.dispatch_rank` in `TASK_QUEUE_BUCKET` stores the compact `u8` discriminant via `as_u8()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum DispatchRank {
    /// Priority 0 work (any milestone or none, active or frozen/candidate).
    P0 = 0,
    /// Active milestone marked blocker or its open transitive prerequisite on a focused board.
    BlockerOrPrereq = 1,
    /// Other eligible task in the board's focused milestone scope.
    FocusedScope = 2,
    /// Task on a board with no active focus (keeps 100% no-focus parity).
    Unfocused = 3,
    /// Task in another milestone, including a bug even with spillover off.
    Spillover = 4,
    /// Task in no milestone, including a bug even with backlog off.
    Backlog = 5,
}

impl DispatchRank {
    /// Compact numeric order key written into `TaskDue.dispatch_rank`.
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "hold", rename_all = "snake_case")]
pub enum FocusHold {
    /// Held because milestone `milestone` is in feature freeze or release candidate.
    Frozen { milestone: MilestoneId, milestone_name: String, phase: MilestonePhase },
    /// Held because board `board` focuses on `focus` and `spillover` is off.
    SpilloverOff { board: BoardPrefix, focus: MilestoneId, focus_name: String, task_milestone: MilestoneId },
    /// Held because board `board` focuses on `focus` and `backlog` is off.
    BacklogOff { board: BoardPrefix, focus: MilestoneId, focus_name: String },
}

pub enum ScheduleDecision {
    Eligible { rank: DispatchRank },
    Held(FocusHold),
}
```

**Projection invariant for `dispatch_rank` and `focus_hold` on read snapshots (`MilestoneTaskView`, `TaskWhySnapshot`):**
- `dispatch_rank` is `Some(DispatchRank)` **only** when `T.state == TaskState::Open`, `TaskSet::why(T)` is empty
  (dependency-ready, non-live), **and** `MilestonePolicy::evaluate` returns `ScheduleDecision::Eligible { rank }`.
- Every task that is `Active`, `Waiting` (live attempt parked on a wait), `Stalled`, `Deferred`, `Done`, `Failed`,
  dependency-blocked (`!TaskSet::why(T).is_empty()`), or `Held(_)` projects **`dispatch_rank: None` (`null` in JSON)**.
- A live/parked attempt (`Active` or `Waiting`) is never held by focus or freeze (`focus_hold: None`, `dispatch_rank: None`;
  its fired wait starts first unconditionally without a dispatch rank).
- A dependency-blocked `Open` task (for example, `web-w4` blocked on an open prerequisite while its milestone is frozen)
  projects `dispatch_rank: None` alongside its computed `focus_hold` (if any), so `why` and milestone detail show both
  what blocks readiness and what freeze/focus would hold.

**Evaluation rules for a dependency-ready task `T` on board `B` (with active focus `F = focus.active_focus(B)` and
`M_t = task_milestone(T)`):**

1. **Reviews (`T.kind == TaskKind::Review`):**
   - Look up `parent = set.get(T.id.parent())`; `M_p = parent.and_then(task_milestone)`.
   - Helper `started_before_freeze(parent, M)` = `parent.live_attempt().is_some_and(|a| a.fence < M.frozen_seq)` (uses
     exact monotonic `TASKS_BUCKET` sequence `Attempt::fence`, `tasks.rs:666`, immune to clock skew).
   - If `T.priority == 0` or `parent.is_some_and(|p| p.priority == 0)`: `Eligible { rank: P0 }`.
   - **Reviews of a frozen milestone's own tasks are NEVER held by that milestone's freeze** (`docs/spec/tasks.md:170-174, 199, 203`):
     - If `M_p = Some(M)` where `M` is `FeatureFreeze | ReleaseCandidate`: `M`'s freeze permits ALL reviews of `M`'s own
       tasks (ordinary tasks, bugs, epics, decisions alike).
   - **Focused board freeze (`F = Some(M_f)` where `M_f` is `FeatureFreeze | ReleaseCandidate`):**
     - Eligible iff ANY of: (a) `M_p == Some(M_f)` (any task of `M_f`), (b) `parent` is in `M_f.exceptions`, or
       (c) `started_before_freeze(parent, M_f)`.
     - Otherwise (out-of-milestone review of a post-freeze non-P0 non-excepted task): return `Held(Frozen { milestone: M_f })`.
   - **Active focus (`F = Some(M_f)` where `M_f` is `Active`) or no focus (`F == None`):**
     - All eligible reviews enter `TASK_QUEUE_BUCKET` (in `dispatch::next`, every eligible review runs in the review
       slot after fired waits and ahead of new tasks, `docs/spec/tasks.md:199`). Their `dispatch_rank` matches `M_p`'s
       rank so reviews of P0/milestone blockers sort first among eligible reviews.
2. **P0 and bugs** (ants-x6s, [Starting work with a focus](../spec/tasks.md#starting-work-with-a-focus)).
   Compute `rank(T)` once. If `T.priority == 0` or `T.kind == TaskKind::Bug`, return `Eligible { rank }`.
   P0 stays first. A bug keeps its ordinary rank, including an external prerequisite's rank during freeze or
   candidate. Neither the board's settings nor a freeze holds it. Scope, priority and readiness stay unchanged.
   A review still takes step 1, so a post-freeze start of an outside bug grants its review no exception.
3. **Own milestone freeze check (`M_t = Some(M)` where `M.phase` is `FeatureFreeze | ReleaseCandidate`):**
   - Binds `T` on **every board, focused on `M` or not** (`docs/spec/tasks.md:173-174`).
   - If `!M.exceptions.contains_key(&T.id)`: return `Held(Frozen { milestone: M })`.
4. **No active focus on `B` (`F == None`):**
   - Return `Eligible { rank: Unfocused }`. (For any board with no active focus and no frozen-milestone task, every P0
     has `rank = 0` and every P1–P4 has `rank = 3`, preserving exact existing `(priority, created_at, id)` order.)
5. **Active focus `F = Some(M_f)` on `B`:**
   - **If `M_f.phase` is `FeatureFreeze | ReleaseCandidate`:**
     - If `M_t == Some(M_f)` (already passed the exception check in step 3):
       `rank = if prereqs(M_f).contains(&T.id) { BlockerOrPrereq } else { FocusedScope }`; return `Eligible { rank }`.
     - If `prereqs(M_f).contains(&T.id)` AND `M_f.exceptions.contains_key(&T.id)`:
       return `Eligible { rank: BlockerOrPrereq }`.
     - Otherwise (spillover, backlog, non-excepted prerequisite outside scope): return `Held(Frozen { milestone: M_f })`
       **regardless of `spillover` or `backlog` settings** (`docs/spec/tasks.md:203-204`).
   - **If `M_f.phase` is `Active`:**
     - If `prereqs(M_f).contains(&T.id)`: return `Eligible { rank: BlockerOrPrereq }` (since `B` focuses on `M_f`,
       cross-board prerequisites of `M_f`'s open marked blockers rank here on `B`; on a `Pending` or non-participating
       board `B2`, `F != Some(M_f)`, so `M_f` never overrides `B2`).
     - If `M_t == Some(M_f)`: return `Eligible { rank: FocusedScope }`.
     - If `M_t == Some(M_other)` (`M_other != M_f`):
       if `!board_policy.spillover` → `Held(SpilloverOff { .. })`; else `Eligible { rank: Spillover }`.
     - If `M_t.is_none()` (backlog):
       if `!board_policy.backlog` → `Held(BacklogOff { .. })`; else `Eligible { rank: Backlog }`.

### 4.2 `queue::due`, `TaskDue`, `due_order`, Missed-Delete `since` Reset, and Stall Revalidation

> **As built (`.9.1`).** A per-task sequence replaces the board-wide `board_policy_seq(B)` and its persisted
> `last_unheld_seq`/`last_unheld_at` below. `MilestonePolicy::policy_seq(T)` is the sequence of the last record that
> could have changed what the policy makes of `T` (rank or hold), the maximum of:
> - `FocusTable::changed[B]`, the `_m.focus` record that last changed board `B`'s focus, or its spillover or backlog
>   while it focuses (on a board focusing on none they change no answer, so its entries keep their clocks), kept once
>   the board focuses on none again;
> - while `B` names a focus `F`, `F.phase_seq` and the record that last changed `B`'s part in `F`;
> - for each milestone `M` the task (or, for a review, the task it reviews) is or was in, `M.task_seq[T]`, the record
>   that last moved it there (scope added or removed, blocker marked, exception granted or revoked, carried over,
>   duplicate resolved, kept after it leaves), and `M.phase_seq`; while `focus(B)` is none (no
>   focus named, or one not live or not accepted for `B`), which only a freeze holds, a milestone never frozen
>   counts not at all and one that left a freeze (`M.frozen` set) by `M.phase_seq` alone, and a review, which no freeze
>   of its task's milestone holds, counts none of them;
> - once `focus(B)` or a frozen milestone touches the task, its own and its reviewed task's `priority_seq` and `graph_seq`;
>   and while it is a prerequisite of `focus(B)`, its own prerequisite since (`prerequisites_since`): over the paths
>   that make it one, the earliest record from which the path has held, each path taking the latest `graph_seq` along
>   it and the `F.task_seq` of the blocker it starts from (`Milestone::task_seq_of`: for a blocker marked before
>   `task_seq` existed, `F.created`, which no later record moves). A change to another prerequisite's path
>   leaves it as it was.
>
> It is 0 for a task no focus or milestone touches, so its entry is written as before milestones. Each of its
> inputs is the stream sequence of a record: a task's `priority_seq` and `graph_seq` as read, and `phase_seq`,
> `task_seq` and `FocusTable::changed` as the writer sets them at `view.upto + 1`, which is the record's own sequence because
> `DirectKv::append` stores it at `stream_last + 1` or not at all. So it is batch-independent and restart-identical,
> and the record lifting a hold is always one of its inputs and the latest of them. `queue::due` stores it as
> `TaskDue::focus_seq` on each eligible non-live entry (live attempts: rank 0, `focus_seq` 0, unchanged by any focus)
> and writes no entry for a held task. `queue::write` keeps `old.since` only when the reason **and** `focus_seq` are the
> same, so a lifted hold restarts the clocks, also when the held entry's delete was missed or the keeper restarted in
> between: the lift moved `policy_seq(T)` past the stale entry's. `.9`'s `Stalled` fence compares `stalled.focus_seq`
> with `policy_seq(T)` in place of `board_policy_seq(B)`.
>
> The inputs over-count on purpose: a priority or graph edit of a task a milestone touches, or any settings change
> on a focused board, restarts that task's clocks though no hold lifted. That only delays a stall or climb and never
> loses a lift; an optimization must not narrow the inputs below the set of records that can lift a hold.

Extend `TaskDue` (`crates/ants-proto/src/tasks/request.rs:248-272`) with two additive fields:

```rust
#[serde(default)]
pub dispatch_rank: u8, // 0 for live attempts / P0; DispatchRank as u8 for Ready/Pool
#[serde(default)]
pub focus_seq: u64,    // per-board `board_policy_seq(B)` used to project this entry (0 for live attempts)
```

Update `due_order` (`request.rs:306-311`):

```rust
pub fn due_order(a: &TaskDue, b: &TaskDue) -> Ordering {
    fn rank(d: &TaskDue) -> (bool, bool, u8, u8, DateTime<Utc>, &TaskId) {
        (!d.is_due(), d.reason != DueReason::WaitFired, d.dispatch_rank, d.priority, d.created_at, &d.task)
    }
    rank(a).cmp(&rank(b))
}
```

**Deterministic, batch-independent, restart-identical `board_policy_seq(B)`:**
`board_policy_seq(B)` is NEVER derived from a catch-up batch's end `view.upto` (which would differ between two keepers
processing `[focus@100, note@101]` as one batch vs two batches, and cannot be reproduced from `DirectKv::lasts(">")`!).
Instead, each durable record settles its own exact event sequence on read (`Record::settle(seq)`, mirroring
`Attempt::fence`):
- `BoardMilestonePolicy::updated_seq: u64` (sequence of the `_m.focus` record that last modified board `B`'s
  `active_focus`, `spillover`, or `backlog`), plus `last_unheld_seq: u64` and `last_unheld_at: Option<DateTime<Utc>>`.
- `Milestone::last_seq: u64` (sequence of `_m.id.<M>`'s last record), `Milestone::phase_seq: u64` (sequence of the last
  phase change of `M`), **`Milestone::board_last_seq: BTreeMap<BoardPrefix, u64>`** (strictly monotonic per board that
  **ever** had a task scoped into, removed from, carried over from, or departed from `M` — NEVER deleted when `M`'s
  last task on `B` leaves, preventing sequence regression `80 -> 90 -> 80`!), plus `last_unheld_seq: u64` /
  `last_unheld_at: Option<DateTime<Utc>>` and per-task `task_unheld: BTreeMap<TaskId, (u64, DateTime<Utc>)>`.
- `Task::graph_seq: u64` (settled ONLY on `Created`, `Closed`, `Reopened`, `DependencyAdded`, `DependencyRemoved`,
  `DuplicateDepReplaced`, or `Edited { kind }` — NOT on unrelated `Noted`, `AttemptBranch`, etc.!).

`View::board_policy_seq(&self, board: &BoardPrefix) -> u64` is then a **pure function of the last record of each key**:

```rust
pub fn board_policy_seq(&self, board: &BoardPrefix) -> u64 {
    let policy = self.focus_table.policy(board);
    let mut seq = policy.updated_seq;
    if let Some(m_id) = &policy.active_focus {
        if let Some(m) = self.milestones.get(m_id) {
            seq = seq.max(m.last_seq);
            for t_id in m.scope.keys() {
                if let Some(t) = self.set.get(t_id) {
                    seq = seq.max(t.graph_seq);
                }
            }
            for p_id in self.prereqs_of(m_id) {
                if let Some(t) = self.set.get(p_id) {
                    seq = seq.max(t.graph_seq);
                    for b_id in t.blockers() {
                        if let Some(b) = self.set.get(b_id) {
                            seq = seq.max(b.graph_seq);
                        }
                    }
                }
                for c_id in self.set.children(p_id) {
                    if let Some(c) = self.set.get(c_id) {
                        seq = seq.max(c.graph_seq);
                    }
                }
            }
        }
    }
    for m in self.milestones.values() {
        // Strictly monotonic across BOTH current AND departed membership (e.g., adding T to planned M
        // at 90 then removing T back to backlog at 100 advances `board_last_seq[B]` 90 -> 100 and
        // retains it permanently on `_m.id.<M>`, so `board_policy_seq(B)` moves 80 -> 90 -> 100 and
        // never regresses to 80!).
        if let Some(&b_seq) = m.board_last_seq.get(board) {
            seq = seq.max(b_seq);
        }
        if m.has_board_tasks(board) {
            seq = seq.max(m.last_seq);
        } else if policy.spillover {
            seq = seq.max(m.phase_seq);
        }
    }
    seq
}
```

- **Monotonicity, batching, and restart guarantees:**
  - Two keepers processing `[focus@100, note@101]` in 1 batch vs 2 batches AND a third keeper restarting cold via
    `DirectKv::lasts(">")` all derive `board_policy_seq(B) == 100` identically.
  - Adding a due backlog task `T` (projected at `80`) as board `B`'s only task in planned `M` at `90` (held) then
    removing `T` back to backlog at `100` sets `M.board_last_seq[B] = 100` and `M.task_unheld[T] = (100, t_100)`, so
    `board_policy_seq(B)` advances monotonically `80 -> 90 -> 100` (surviving removal and restart!).
  - A pre-hold stall carrying `focus_seq = 80` fails against `100` (`QueueStale`); `queue::sync` writes `T` with
    `focus_seq = 100, since = t_100`; and subsequent `Keeper::repair` runs see `old.focus_seq (100) >= last_unheld_seq(T)
    (100)` and preserve the fresh `since = t_100` across repeated repairs!
- **Mandatory full-board reprojection:** Whenever `board_policy_seq(B)` changes (compared against `prev_board_policy_seq[B]`),
  **every non-closed task (including out-of-scope tasks, backlog tasks, spillover tasks, and reviews) on board `B`** is
  added to `touched`, so `queue::sync` reprojects `entry.focus_seq = board_policy_seq(B)` on every due entry of `B` and
  deletes every newly-held entry on `B`.
- **Missed delete followed by unhold / restart (`since` clock safety):**
  - Suppose `T` became due at `10:00` (`focus_seq = 80`, `since = 10:00`), `M` froze at `seq = 90` (delete missed due to
    transient failure), and `M` unfroze / granted an exception / switched focus at `seq = 100` (`at = 11:55`).
  - Both `_m.focus` and `_m.id.<M>` persist `last_unheld_seq` and `last_unheld_at` (surviving restart).
  - In `queue::write` (`queue.rs:137-145`): preserve `old.since` ONLY when `old.reason == entry.reason` **AND**
    `old.focus_seq >= last_unheld_seq(T)`. Otherwise set `entry.since = now.max(last_unheld_at(T))`, guaranteeing the
    task's stall clock starts afresh even if a prior freeze delete was missed or the keeper restarted.
- **Fencing stale `Stalled` requests (`leads/follow.rs:130-133` & keeper `decide()`):**
  - Add `#[serde(default, skip_serializing_if = "Option::is_none")] pub focus_seq: Option<u64>` to
    `TaskChange::Stalled`. When `leads/follow.rs` stalls an overdue non-live entry (`DueReason::Ready | DueReason::Pool`),
    it populates `focus_seq: Some(due.focus_seq)` alongside `request.last`; for parked wait-deadline stalls
    (`DueReason::Parked`), it sends `focus_seq: None`, leaving parked wait deadlines untouched (`docs/spec/tasks.md:222`).
  - Inside `decide()` for `TaskChange::Stalled` when `task.live_attempt().is_none()`:
    1. Run `MilestonePolicy::evaluate(&view, task, &context.board, now)` → if `Held(hold)`, refuse with
       `TaskRefusal::MilestoneHeld { task, board, hold }` (triggering queue sync).
    2. Compare `stalled.focus_seq` against `current = view.board_policy_seq(task.board())`: if `current > 0` and
       `stalled.focus_seq != Some(current)` (e.g., lead observed `task.last = 75, focus_seq = 80`, freeze landed at `90`
       and lifted at `100` before delivery while `task.last` stayed `75`!), **refuse** with
       `TaskRefusal::QueueStale { task }` (triggering queue sync so the lead re-evaluates against the refreshed `since`!).

### 4.3 Transitive Multi-Hop `View::touched_with_milestones` and Full-Rebuild Equivalence

> **As built (`.9.1`).** A catch-up batch that takes a focus record, or a milestone record that can move the policy
> (`MilestoneChange::moves_policy`: a phase, scope, blocker, exception or board participation change, and a recorded
> candidate, which moves a frozen milestone to `ReleaseCandidate`), writes the queue
> whole (`queue::rebuild`, one scan of `TASK_QUEUE_BUCKET`), which is equivalent to a full rebuild by construction;
> such records are rare beside task changes. A forge observation, target, candidate verification or sign-off,
> attestation or settlement moves
> none of the policy's inputs: a task kept by a record stored before `task_seq` existed counts at the milestone's
> creation (`Milestone::task_seq_of`), not at its last record, which every record moves.
> `Left` sequences the tasks it removes, as `TasksRemoved` does. Any other batch writes `View::touched(moved)` (each task, its old and new parents, what
> it blocks and its reviews) and `View::prereqs_moved()`: each task whose standing or prerequisite since in a
> live milestone changed since the queue was last written, so a removed edge touches the path it ended and an added
> one the path it opened, and a prerequisite whose paths did not change is not touched. A milestone or focus answer writes the queue after its pending
> changes settle; `Keeper::repair` writes it whole every 60 s and after a start.

For every milestone `M` with `phase` in `{Active, FeatureFreeze, ReleaseCandidate}`, compute `prereqs(M)`:

```rust
/// All open tasks transitively required by `M`'s open marked blockers across all boards.
/// Bounded O(V + E), visited-set cycle-safe, diamond-path exact.
pub fn compute_prereqs(set: &TaskSet, milestone: &Milestone) -> BTreeSet<TaskId> {
    let mut visited = BTreeSet::new();
    let mut stack: Vec<TaskId> = milestone.open_blockers(set).collect();
    while let Some(id) = stack.pop() {
        if !visited.insert(id.clone()) {
            continue;
        }
        if let Some(task) = set.get(&id) {
            for blocker in task.blockers() {
                if set.get(blocker).is_some_and(|t| !t.state.is_closed()) {
                    stack.push(blocker.clone());
                }
            }
        }
        for child in set.children(&id) {
            if set.get(child).is_some_and(|t| !t.state.is_closed()) {
                stack.push(child.clone());
            }
        }
    }
    visited
}
```

**Complete `View::touched_with_milestones` invalidation rules:**
`View` caches `prev_prereqs: BTreeMap<MilestoneId, BTreeSet<TaskId>>` and `prev_board_policy_seq: BTreeMap<BoardPrefix, u64>`.
After each `catch_up` batch yielding `(moved_tasks, moved_milestones, focus_changed_boards)`:

1. Start with existing `View::touched(moved_tasks)` (changed tasks, old/new parents, immediate dependents).
2. Recompute `new_prereqs(M)` for every active/frozen/candidate milestone `M`, and insert the **symmetric difference**
   `delta = prev_prereqs(M) Δ new_prereqs(M)` into `touched`.
3. For every `M` in `moved_milestones`: add `old_scope ∪ new_scope` + their open `TaskKind::Review` children to
   `touched`.
4. Recompute `new_seq = self.board_policy_seq(B)` (using the exact pure formula in `§4.2`, never `view.upto`!) for
   every known board `B`. For every board `B` where `new_seq != prev_board_policy_seq[B]` OR `B ∈ focus_changed_boards`
   OR `B` had a task in `delta` OR `B` is affected by a phase/`frozen_at` change of any `M ∈ moved_milestones`:
   - Update `prev_board_policy_seq[B] = new_seq`.
   - Add **ALL non-closed tasks on board `B` (scoped, backlog, spillover, and reviews)** to `touched`!

**Equivalence theorem:** Consider any non-closed task `t ∉ touched` on board `B`. Then `board_policy_seq(B)` did not
change, neither `B`'s focus/policy, nor `focus(B)`'s phase/`frozen_at`, nor any milestone's phase affecting `B`'s
spillover, nor `t`'s own state/readiness/parent/milestone/exception/prereq status changed. Therefore `queue::due` for
`t` is bit-for-bit identical before and after the batch, and `queue::sync(touched)` produces the **exact same
`TASK_QUEUE_BUCKET` entries** (including `dispatch_rank` and `focus_seq`) as `queue::rebuild` at the same state,
regardless of catch-up batching or keeper restart.

### 4.4 Shared Concurrency Fence and Stale `AttemptStarted` Recovery

```text
Daemon (stale queue seq 90)                     Keeper (authoritative TASKS_BUCKET)
───────────────────────────                     ───────────────────────────────────
1. Reads TaskDue (focus_seq=90, rank=2)
2. Sends AttemptStarted(task=T, focus_seq=90)──►3. catch_up() + reconcile_pending() -> view.upto=105
                                                4. decide():
                                                   - check_unpaused, check_channel, check_ready
                                                   - MilestonePolicy::evaluate(T) against seq 105:
                                                     a) Held (Frozen/SpilloverOff/BacklogOff)
                                                        ──► Refused(MilestoneHeld { hold })
                                                            + trigger best-effort board queue sync
                                                     b) Eligible, but focus_seq (90) != board_policy_seq(B) (105)
                                                        ──► Refused(QueueStale { task: T })
                                                            + trigger best-effort board queue sync
                                                     c) Eligible & focus_seq matches:
                                                        DirectKv::append(T, upto=105, key_last)
                                                        - If concurrent focus/freeze landed at seq 106:
                                                          CAS fails! catch_up() -> re-run decide()!
                                                          (Even though T's own key_last did not change!)
5. On Refused(MilestoneHeld):                   ◄──
   passes()=true -> memory.passed.push(due)
   -> Step::Again (picks next eligible task)
   On Refused(QueueStale):
   -> immediate queue re-read (not added to
      memory.passed permanently) -> Step::Again
```

- **Activation rollout gate (`.8` -> `.9.1` -> `.9`):**
  - `ants-nu3.8` and `ants-nu3.9.1` keep `pub(crate) const MILESTONE_DISPATCH_ENABLED: bool = false;` in the keeper.
    `Activate` and non-`None` `SetFocus` return `TaskRefusal::NotYetEnabled` (unit/integration tests opt in via
    `Keeper::with_milestone_dispatch(true)`).
  - `ants-nu3.9` flips `MILESTONE_DISPATCH_ENABLED = true` only once BOTH `.9.1` (queue projection/recovery) and `.9`
    (dispatcher + keeper `AttemptStarted` / `Stalled` revalidation + `QueueStale` retry) are present together.

> **As built (`.9`).** The gate is gone: `ACTIVATION_ENABLED`, `Keeper::with_activation` and
> `TaskRefusal::NotYetEnabled` are removed, so `Activate` focuses boards on every keeper. `decide()` runs
> `check_policy` after `check_ready` for `AttemptStarted`, and for `Stalled` of a task with no live attempt (a stall of
> a live attempt keeps to its fence): `Held` refuses `MilestoneHeld`, and `focus_seq.unwrap_or(0) != policy_seq(T)`
> refuses `QueueStale` (the per-task sequence of `§4.2`, as built, in place of `board_policy_seq(B)`), so a task no
> focus or milestone touches starts naming no entry or 0, as before milestones. Either refusal syncs the task's entry
> (the whole queue first when a policy record is still to be written), not the board's. The dispatcher sends the
> entry's `focus_seq`, and treats both refusals as any refusal it passes over: `memory.passed` matches an entry by its
> `since`, which a rewrite at a new `focus_seq` resets, so the entry written again is taken up on the next read. The
> leads send the entry's `focus_seq` with the stall of a ready or pool task, none with a parked one's; a `Recovered`
> is not checked against the policy.

---

## 5. Visibility, Read Boundary, and Permissions (Unreleased `PERMISSIONS_VERSION = 5`)

### 5.1 Credential-Isolated Read-Only Keeper RPC (`ants.taskread.*`)

Direct bucket reads (`crates/ants-client/src/client/tasks.rs:57-80`) cannot enforce per-board visibility, and
`Permissions::for_web(human)` subscribes to `_INBOX.<human>.>` (`crates/ants-proto/src/permissions/web.rs:71`), so
human CLI replies MUST NOT share `_INBOX.<human>.>`!

We define three strictly separated request/reply channels served by the keeper:

| Credential class | Publish subject (pinned by JWT) | Reply subject (subscribe) | Isolated from |
|---|---|---|---|
| **Ant / Assistant** | `ants.taskread.<ant>` | `_INBOX.<ant>.taskread` (covered by `_INBOX.<ant>.>`) | Other ants, humans, web devices |
| **Web device (`Permissions::for_web`)** | `ants.taskread.<human>.web` | `_INBOX.<human>.taskread.web` (covered by `_INBOX.<human>.>`) | Human CLI replies, ants, other humans, all writes (`taskadm*` absent) |
| **Human CLI / `ants chat` (`Role::Human`)** | `ants.taskread.<human>.person` | `_PERSON.<human>.taskread` (added ONLY to `human_rights`, NEVER in `for_web`, `for_assistant`, or `for_user(Ant)`) | Web devices (even of the same human!), assistants, ants, other humans |
| **Webhook / Observer** | None | None | All `taskread` subjects |

- `Permissions::for_assistant(assistant, human)` strips `subject::taskread_human(assistant)` and
  `_PERSON.<assistant>.taskread` in `permissions/assistant.rs` (just as line 102 strips `taskadm_human`), so an
  assistant always queries as the ant it is on `ants.taskread.<assistant>` → `_INBOX.<assistant>.taskread`.
- `Permissions::for_task_keeper()` adds `subscribe` on `ants.taskread.*`, `ants.taskread.*.person`,
  `ants.taskread.*.web`, `publish` on `_INBOX.*.taskread` (3 tokens, ant only), `_INBOX.*.taskread.web` (4 tokens,
  web only — never `_INBOX.*.taskread.*` or `>` so ant and web reply namespaces never overlap), `_PERSON.*.taskread`
  (3 tokens, human CLI only).
- In the test `web_credentials_hold_only_rights_of_a_human_s` (`crates/ants-proto/src/permissions/web.rs:126`), explicitly
  except `subject::taskread_web(human)` alongside `hub_version` because `Permissions::for_user(human, Role::Human)`
  grants `ants.taskread.<human>.person` rather than `.web` specifically to enforce credential-class isolation.

**Concurrent Same-User Request Correlation (`request_id`, Subscribe-Before-Publish, Zero Transport Changes — G6):**
- Multiple open browser tabs, web devices, or parallel widget fetches of the same human share
  `_INBOX.<human>.taskread.web` (all carrying identical web `ReadScope`; CLI replies remain cryptographically isolated
  on `_PERSON.<human>.taskread`, which `Permissions::for_web` cannot subscribe to).
- Every `TaskReadRequest` carries `id: Uuid` (UUIDv7), `by: UserId`, and `route: TaskReadRoute` (`Ant | Person | Web`).
  The keeper verifies `request.check_subject(&msg.subject)` against the exact authenticated NATS subject, **ignores any
  NATS `msg.reply` header**, computes the reply subject strictly from `(by, route)`, and publishes a `TaskReadReply`
  echoing `request_id: request.id`, `by`, and `route`.
- `ants-client` executes **subscribe-before-publish** over the existing `Transport::{subscribe, publish}` calls
  (identical to `Client::ask_task` at `crates/ants-client/src/client/tasks.rs:30-49` and `Client::memories` at
  `crates/ants-client/src/client.rs:376-385`, requiring zero changes to `Transport` or `ants-web`'s `page/src/nats.ts`):
  1. Subscribe to `request.reply_subject()` before publishing.
  2. Publish serialized `TaskReadRequest` to `request.subject()`.
  3. Drain incoming messages until a non-relayed (`!relayed::heard_relayed`) `TaskReadReply` arrives whose
     `reply.request_id == request.id` AND `reply.check_subject(&msg.subject).is_ok()`, bounded by an **overall
     per-request deadline** (`TASKREAD_WAIT = 10s`, decrementing remaining budget on each foreign same-human reply so
     traffic from sibling tabs can never extend or starve the timeout).
  4. Drop the subscription once matched (`ants-nu3.10` may alternatively multiplex over one shared subscriber per
     `Client` instance on the exact same wire contract).
- CLI isolation is unchanged: CLI/TUI clients publish to `ants.taskread.<human>.person` and subscribe ONLY to
  `_PERSON.<human>.taskread`; web devices can neither publish to `.person` nor subscribe to `_PERSON.>`.

**Grant-Derived Web Capability (`Capabilities::taskread`) and Renewal Without Version Gates (G2):**
- In `crates/ants-client/src/device.rs`, **`Capabilities::taskread: bool`** joins `Capabilities::tasks_read`, which
  stays: v5 `Permissions::for_web` keeps its raw task reads (§5.3, `ants-7mc`).
- `Capabilities::of(human, rights, domain, version)` (main's signature, plus a `web: bool` from `Session.web`) derives `taskread` **purely from JWT allow lists** (never from
  `permissions_version`, per `docs/spec/clients.md:126-128`):
  - For web credentials (`web == true`):
    `rights.publishes(&subject::taskread_web(human)) && rights.hears(&subject::taskread_web_reply(human))`
  - For human CLI credentials (`web == false`):
    `rights.publishes(&subject::taskread_human(human)) && rights.hears(&subject::taskread_human_reply(human))`
  - On an unauthenticated server (`Capabilities::all()`): `taskread: true`.
- `Session` (`crates/ants-client/src/client.rs:37`) adds `pub web: bool` (`true` from `Credentials::session()`, `false`
  from CLI / `unauthenticated` unless explicitly configured), so `Client` deterministically selects
  `TaskReadRoute::Web` vs `TaskReadRoute::Person`.
- **Older credentials:** a web JWT without `ants.taskread.<human>.web` evaluates `capabilities.taskread` to **`false`**
  with no version gate. The page then hides the milestone views and offers credential renewal
  (`docs/spec/clients.md:127-128`); its boards, tasks and PR threads read as before. Calling a `taskread`-backed
  `Client` method when `!capabilities.taskread` fails immediately locally with `ErrorKind::CapabilityMissing {
  capability: "taskread" }` without publishing on NATS.

### 5.2 Board Visibility: None in v1 (`ants-7mc`)

v1 ships **no `BoardVisibility`** (§5.4; quang, 2026-12-16, ants-7mc): every member of a colony reads every
board (`docs/spec/tasks.md:170`), and every reader, a web device included, reads every board's milestone projections
through the keeper unredacted. `ReadScope` survives only as what the keeper derives from the authenticated subject to
route the reply (`Ant | Person | Web`, §5.1); it filters nothing.

The spec's rule for a viewer whose credentials cannot read a board (`docs/spec/tasks.md:170-173`) stands for when
visibility comes; that design starts from §5.4's Option B, since a board hidden only in its task records is not hidden.
Until then the following are **out of v1**, and every later section, fixture and task flag that names them describes
that future work, not v1: `BoardVisibility` and `Board::visibility`; the `RedactingProjector`; `BlockerRef::Restricted`,
`MissingBlocker(Restricted)`, `CycleNode::RestrictedBoard`, `EvidenceTarget::Restricted`,
`RemovalPreviewItem::Redacted`, `PreviewInvalidationReason::RestrictedBoardChanged`, `Unlinked::Restricted`,
`TaskReadDenial::{Restricted, CutoverIncomplete}`; `TaskReadOp::PullThreads`, `PullThreadsSnapshot`,
`Client::pull_threads_batch`, the move of `pulls` into `ants-proto` and `resolve_pull_threads_scoped` (§5.3); the
`redacted_counts` and `redacted_*` fields of `MilestoneBoardSnapshot`; `viewer.restricted_boards`; and `boards_seq`,
which served only to reproject a board whose visibility flipped (`log_seq` and `as_of` remain). The canonical fixtures
in `crates/ants-proto/tests/fixtures/milestones/` are built with every board readable: where §8's fixtures show board
`hub` restricted, v1's fixture shows it as a readable board.

The typed read outcomes of §5.1 keep their split: `Err(Error)` is a transient failure or a local preflight error
(`ErrorKind::Transport(NotPermitted)` is not transient: Web clears the dependent views and offers renewal), and
`Ok(ReadOutcome::Denied(TaskReadDenial::{NotFound { what }, Invalid { why }}))` is the keeper's definitive answer, on
which Web clears what it cached of that resource. A fresh `Ok` snapshot on refresh or reconnect replaces cached rows.

### 5.3 Non-Circular Cutover, Single `PERMISSIONS_VERSION` Owner, and Raw-Read Alignment

**Single owner of milestone `PERMISSIONS_VERSION` changes (joining unreleased `5`):** **`ants-nu3.4` (`ganondorf-wire`)**,
reviewed by `ganondorf-auth` and `rauru`. Because `origin/main` already carries unreleased `PERMISSIONS_VERSION = 5`
(`ants-iun`, `e9eb66d7`, while latest release tag `v0.16.0` carries `4`), per quang's 2026-12-15 batching rule (one
permissions cutover per unreleased batch), `.4` joins unreleased v5 (`--before 5`, `min_permissions_version: 5`) with
no further bump — bumping to `6` only if a release tag carrying `5` ships before `.4` lands.

**Non-circular rollout sequence (resolving `web-3g7 → .10 → .8 → .6` with zero circularity and zero `_m.*` leak window):**
Because `ants-web` builds against a pinned `ants-client` **release tag** (never `ants` `main` mid-epic,
`docs/spec/clients.md:139-141`) and hubs + the latest web page upgrade together before 1.0 (`clients.md:120-124`), the
dependency graph is strictly acyclic:

1. **`ants-nu3.4` (`ganondorf-wire`):** Single PR adds milestone permissions to unreleased `PERMISSIONS_VERSION = 5` (bumping to `6` only if a tag carrying `5` ships first):
   - Adds `ants.taskread.*` / reply subjects to `for_user`, `for_assistant`, `for_web`, and `for_task_keeper`.
   - **Keeps every raw read `ants-iun` gave `Permissions::for_web`** (direct gets of `BOARDS_BUCKET`, `TASKS_BUCKET`,
     `TASK_QUEUE_BUCKET` and `TRAIL_RUNS_BUCKET`, `STREAM.INFO` of the tasks bucket, and their `ants.kv.<bucket>.>`
     republish; `docs/spec/clients.md:130-132`). They were to be retired only to keep a restricted board off the bus,
     and v1 restricts none (§5.2, `ants-7mc`); the web's board, task and queue views keep reading them. The web
     reaches the keeper only for what the keeper computes: milestones, removal previews and `why`.
   - **No `TaskReadOp::PullThreads` in v1.** With the raw task reads kept, `ants-client`'s `Client::pull_threads`
     keeps resolving PR threads locally, unchanged; `PullLink`, `Tie`, `LinkedThread`, `Unlinked`, `PullThreads` and
     `pulls::resolve` stay in `ants-client`. §7's `PullThreads` op, `Client::pull_threads_batch` and Fixture 4
     describe the keeper-side resolution a future visibility design would need.
2. **`ants-nu3.6` (`ganondorf-auth`):** Proves `_PERSON` vs `_INBOX` reply isolation and the `PERMISSIONS_VERSION = 5`
   NATS ACL tests: a web credential publishes only `ants.taskread.<human>.web` and hears only
   `_INBOX.<human>.taskread.web` of the taskread subjects, writes no task bucket, and reads no `FORGE_STATE_BUCKET`
   (see `§12` item 1 on joining unreleased v5, bumping to 6 only if a tag carrying 5 ships before `.4` lands).
3. **`ants-nu3.8` (`ganondorf-tasks`):** Implements keeper `answer_read()` serving `ListMilestones`, `ShowMilestone`,
   `RemovalPreview` and `TaskWhy` over `ants.taskread.*`.
4. **`ants-nu3.10` (`ganondorf-wire`):** Implements wasm32-clean `Client::milestone*` in
   `ants-client`, verified with real keeper round trips.
5. **Release boundary & `web-3g7`:** nothing the web reads today is taken away in v5, so no pre-cutover PR in
   `ants-web` is needed; `web-3g7` adds the milestone views on the `ants-client` tag carrying `.10`.

**No web read cutover in v1 (`ants-7mc`).** The cutover certificate (`ColonySettings::web_read_cutover`), `ants auth
retire-web-perms` and the keeper's fail-closed gate existed only so no pre-v5 web key could read a `WebRestricted` board
raw; with nothing restricted in v1 (§5.2) there is nothing to keep a pre-v5 web key from, and none of them is built.
Pre-v5 web keys lack `ants.taskread.<human>.web`, so their page hides the milestone views and offers renewal (§5.1). The
keeper reads no `COLONY_SETTINGS_BUCKET` for milestones.

### 5.4 What Web Credentials Still Read of a Restricted Board's Work (`ants-7mc`)

**Finding (rauru-wire for `ants-j9t`, verified at `af21572d`).** §5.2 and §5.3 retire the raw task reads from
`Permissions::for_web`, but a v5 web credential keeps rights that carry the *work* of a `WebRestricted` board, not
only its records. Retiring `DIRECT.GET.KV_ants_tasks` hides the task's body from the board view while the start prompt
that quotes it stays readable. None of these rights can be narrowed by board in NATS ACLs: no subject they read names
a board.

| Right in `for_web` (`crates/ants-proto/src/permissions/web.rs`) | Carries restricted text? | Why ACLs cannot scope it by board |
|---|---|---|
| `$JS.API.DIRECT.GET.ANTS`, batched (`:71`) | Yes: the attempt's start prompt and every reply, `ask_ant` sub-threads, thread notes, approval requests, the tool timeline (`ants.timeline.<thread>.<ant>`), dead letters, `#ants-tasks` channel posts | The filter (`next_by_subj`) rides in the request body (`ants-client/src/requests.rs:105-133`); a subject form returns only the last message of one subject. Message subjects name sender and recipient (`subject::inbox`), never a board. Only human-to-human text is sealed (`envelope.rs:163-167`). |
| `ants.status.*.*` (`:101`) | Yes, live: `StatusUpdate::{Message, Thought, Tool, Plan, Step}` text, tool titles and paths (`status.rs:186-300`) | `ants.status.<ant>.<thread>` names a thread; which board a thread works for, through spin-offs, is known to no ACL. |
| `ants.memories.*` / `ants.memoried.*` (`:89`, `:103`) | Yes: memories quote the work they were learned on | The reply goes to every subscriber of `ants.memoried.<ant>`, not to the asker, and the asker `by` is a payload field the daemon checks only for being a human (`ants-daemon/src/daemon/memories.rs:76-81`): harmless while every human may read every ant's memories, a hole once any may not. |
| `DIRECT.GET.KV_ants_trail_runs` and `ants.kv.ants_trail_runs.>` (`:84`, `:106`; kept by §5.3) | Yes: a run linked to a restricted attempt holds its args, step labels, logs and result | Run keys name the run, not the board. |
| `ants.forge.>` (`FORGE_EVENTS`, `:104`) | Partly: pull request titles and branches, which often name the task | Forge events are the repository's, published before any board is known. |
| Own inboxes, `HUMANS`, `COLONY`, `TEAMS`, `IDENTITIES`, own `THREADS` keys, `OWNERS` put, `MACHINES._account` | No task text | — |

**What enforcing it would take (Option B).** One rule, applied on every surface: a thread belongs to the board of the
attempt it descends from. That needs (1) lineage on the wire, `Envelope::root: Option<ThreadId>` set by the daemon on
every spin-off (`ask_ant`, `handoff`, trail steps and child runs, channel posts of a task thread); (2) a keeper index
root thread → attempt → board; (3) `TaskReadOp::ThreadMessages { thread, after, batch }` over
`ants.taskread.<human>.web` replacing `DIRECT.GET.ANTS` in `for_web`, with the human's own threads through
`_INBOX.<human>.stored.>`; (4) status of restricted-rooted threads on a separate `ants.rstatus.<ant>.<thread>` that web
credentials do not hear; (5) memories answered to the asker's inbox, leaving out those learned on restricted threads for
a web asker; (6) trail runs read through the keeper like tasks; (7) forge events accepted as the repository's. Cost: L,
across ants-proto, the daemon, the keeper, ants-client and ants-web, plus a lineage gap for every thread started before
it lands.

**Decision for v5: Option A (quang, 2026-12-16, ants-7mc).** On `ants-g2m` (2026-12-15) quang chose to keep
web-restricted boards in v1, over dropping `--visibility web-restricted`. After this finding quang reversed that,
choosing to drop board visibility over shipping it as an exception or enforcing it (Option B): a restriction that does
not hold is worse than none, as a lead would set it believing the board private. `docs/spec/tasks.md:170` reads that
every member reads every board today, its web devices included; the rule for a viewer whose credentials cannot read a
board stands for when visibility comes. So v5 ships **no `BoardVisibility`**:

- §5.2's `BoardVisibility`, `ReadScope::web` redaction, `RedactingProjector` and the `Restricted` variants
  (`BlockerRef`, `CycleNode`, `EvidenceTarget`, `Unlinked`, `TaskReadDenial`, `PreviewInvalidationReason`) leave v1;
  every reader, web included, reads every board through the keeper's projections unredacted.
- §5.3's cutover certificate (`ColonySettings::web_read_cutover`, `ants auth retire-web-perms`, the keeper's
  fail-closed gate) leaves v1, and so does the retirement of the web's raw task reads it guarded: with nothing
  restricted, they expose nothing a member may not read.
- `ants-nu3.4` adds `ants.taskread.*` for the milestone views, keeps the web's raw task reads and the rights above,
  adds no `TaskReadOp::PullThreads` and no `--visibility` flag (§5.3); `ants-nu3.6` keeps the reply-isolation tests
  (`_PERSON` vs `_INBOX`) and drops the restriction and cutover matrix.
- The spec's "tasks a viewer cannot read" holds for a future reader with scoped credentials; whoever specifies one
  specifies Option B with it, and its own design names this table.

**Rejected: `WebRestricted` as an accepted exception.** Shipping the flag while it hides the board's records but not its
conversations, live status, memories and trail runs contradicts the rule's own "so ... nothing private shows"
(`docs/spec/tasks.md:173`); quang chose against it (2026-12-16, ants-7mc).

---

## 6. Scope Removal, Release-Inclusion Evidence, Disarm Resolution, and Anthub Contract (`ants-nu3.8.1`, `hub-m77`)

Removing work from a milestone (`RemoveTasks`, `Leave` with scoped tasks, or `Closed { duplicate_of }` Case 3 leaving a
milestone) changes the plan and nothing else: it NEVER deletes commits, closes tasks, mutates git, inspects a repository,
or calls a forge (`docs/spec/tasks.md:224-278`, Principle 7). All forge and git actions (cancelling auto-merge, checking
`git merge-base --is-ancestor`, reverting commits, building and verifying candidates) remain external and are performed
by authorized actors.

### 6.1 Board Targets, Three-Part Evidence, and Non-Exclusion Rules

Evaluated purely inside `crates/ants-daemon/src/tasks/keeper/forge/evidence.rs` from three sources only: (a) `TASKS_BUCKET`
(`Task.links`, `Task.attempt`, `Task.deps`, `Milestone`), (b) authorized records on `_m.id.<M>` (`BoardTarget`,
`ContainmentAttestation`, `CandidateRecord.verified`), and (c) optional fresh active `FORGE_STATE_BUCKET`
(`now - meta.put_at` in `[0, 5m)`, `keeper/forge/state.rs:22`, `meta.covered` and `meta.boards_covered` for foreign
accounts per `docs/design/forge-waits.md:155-159`, account-rename resolution via `State::resolve_account`).

#### Board Target & Active Target Resolution

Each participating board `B` names its own release target (`docs/spec/tasks.md:233-235`), stored on `BoardParticipation`:

```rust
/// Mutable repository + branch target configured by an actor managing board `B` (`manages_board(by, B)`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardTarget {
    /// Canonical repository URL (`https://<host>/<account>/<repo>`, lowercased scheme/host, no `.git` or
    /// trailing slash; matches `ForgePull.base_url + "/" + ForgePull.repo` on a bus forge and works uniformly
    /// for external forges without depending on Anthub). Guarantees identical branch refs across distinct repos
    /// or hosts (e.g. `quang/ants:main` vs `other/ants:main`) never collide.
    pub repo: String,
    /// Target branch ref (e.g. `"main"`, `"release/0.9"`; 1..=MAX_TASK_FIELD, no whitespace/control/`..`).
    pub branch: String,
    /// Optional externally resolved branch tip recorded by `manages_board(by, B)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tip: Option<ResolvedBranchTip>,
    pub set_by: UserId,
    pub set_at: DateTime<Utc>, // NATS server clock
    pub set_seq: u64,          // _m.id.<M> seq when repo, branch, or tip last changed
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedBranchTip {
    /// Exact 40-hex commit SHA (`is_commit_sha`).
    pub sha: String,
    /// External observation time (strict RFC 3339 UTC; must satisfy `as_of <= server_now + CLOCK_SKEW`).
    pub as_of: DateTime<Utc>,
    pub recorded_by: UserId,
    pub recorded_at: DateTime<Utc>, // NATS server clock
}

/// Active evidence target evaluated for a board (projected per `ReadScope`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EvidenceTarget {
    /// Active when a candidate has been recorded on board `B` (supersedes branch target while retaining `B.target`
    /// on `BoardParticipation`). Scoped to board `B` and matched strictly on `(version, commit)` so setting or
    /// updating `B.target` after an attestation never causes a false `TargetMismatch`.
    Candidate {
        version: String,
        commit: String, // exact 40-hex candidate SHA
    },
    /// Active when no candidate is recorded and `B.target` is configured.
    Branch {
        repo: String,
        branch: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip_sha: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip_as_of: Option<DateTime<Utc>>,
    },
    /// Neither a candidate nor a board target has been configured yet.
    Unset,
    /// Viewer cannot read board `B` (`!scope.can_read(B)`): emits zero repo, branch, SHA, or version detail.
    Restricted,
}
```

- **Active target precedence:** If `B.candidate` is `Some(c)`, the board's active target is `EvidenceTarget::Candidate { version: c.version, commit: c.commit }`. Otherwise, if `B.target` is `Some(t)`, it is `EvidenceTarget::Branch { repo: t.repo, branch: t.branch, tip_sha, tip_as_of }`. Otherwise `EvidenceTarget::Unset`.
- **Authority:** `MilestoneOp::SetBoardTarget` and `MilestoneOp::RecordBranchTip` require `manages_board(by, B)` and `B` `Accepted` in `M` (else `NotAllowed`).

#### Three Evidence Kinds Shown Strictly Apart (`TaskRemovalEvidence`)

Replace the prior single mutually-exclusive `InclusionEvidence` enum (and remove `NotMerged`, which risked implying exclusion) with three independent, redaction-safe slots per task (`docs/spec/tasks.md:236-246`):

```rust
/// Redaction-safe evidence wrapper.
/// On readable boards, `Unknown` carries a concrete `reason`.
/// On unreadable boards (`!scope.can_read(B)`), `reason` is ALWAYS `None` (omitted from JSON) so zero detail leaks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum EvidenceSlot<T> {
    Known(T),
    Unknown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<EvidenceUnknownReason>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceUnknownReason {
    NoForgeOnBus,
    ForgeStale,
    ExternalForgeHost,
    PullMissingFromForgeState,
    TargetUnset,
    BranchTipUnresolved,
    LandingCommitUnknown,
    AttestationMissing,
    TargetMismatch,
    EvidenceStale,
    AttestationUnauthorized,
    CandidateNotPinned,
    CandidateUnverified,
    VerificationUnauthorized,
    CandidateInvalidated,
    NotNamedInVerification,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedPrState {
    Open,
    Closed,
    Landed,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandedSource {
    ForgeBusState,
    TaskLogLink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ObservableArmState {
    /// Missing/stale/external/malformed readiness, terminal pull, or `ForgeArm::Unknown`.
    /// ALWAYS renders as `unknown` — never as "left to do" or "unarmed".
    Unknown,
    Unarmed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<crate::forge::ForgeUnarmedReason>,
    },
    Armed,
    Queued,
}

/// Kind 1: Pull request landing evidence (always shown beside a candidate once one is recorded).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandedEvidence {
    pub pr_url: String,
    /// Canonical repository URL where the PR landed (`base_url + "/" + repo`, or canonical URL repo prefix).
    pub repo: String,
    /// Target branch ONLY when supplied by fresh forge bus state; NEVER copied from `BoardTarget.branch`.
    /// `None` renders as `unknown` in v1 (see §6.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// The commit landing produced (`ForgePull.merge_sha` / `MergedPull.merge`).
    /// For squash merges this is the merge commit, NEVER the PR `head`. `None` => containment stays `Unknown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landing_commit: Option<String>,
    /// PR head commit at landing (kept strictly apart from `landing_commit`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// NATS server-clock observation time (`meta.covered` / `min(meta.covered, meta.boards_covered)` for bus
    /// state, or task-link event `at` for `TaskLogLink`; NEVER `ForgePull.at`, which is forge-clock).
    pub observed_at: DateTime<Utc>,
    pub source: LandedSource,
}

/// Kind 2: Git history containment of `landing_commit` in the board's current active target.
/// Known ONLY from an authorized `MilestoneOp::AttestContainment` (`manages_board(by, B)`).
/// History ONLY — a later revert can undo contained code, and a cherry-pick can carry code without ancestry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContainedEvidence {
    pub landing_commit: String,   // must equal `LandedEvidence.landing_commit` (merge_sha for squash)
    pub target: EvidenceTarget,   // must equal board's current active target (`Branch` w/ tip SHA or `Candidate`)
    pub attested_by: UserId,      // checked `manages_board(by, B)` at write AND defensively at read
    pub observed_at: DateTime<Utc>, // external observation UTC timestamp
    pub recorded_at: DateTime<Utc>, // NATS server-clock record time
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,     // <= MAX_TASK_REASON, scrubbed on terminal surfaces
}

/// Kind 3: Content-level verification against the board's current uninvalidated candidate.
/// Known ONLY from `MilestoneOp::VerifyCandidate` (`manages_board(by, B)`) explicitly naming the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedCandidateEvidence {
    pub target: EvidenceTarget, // always `EvidenceTarget::Candidate { version, commit }`
    pub verified_by: UserId,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrRemovalEvidence {
    pub pr_url: String,
    pub pr_state: ObservedPrState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub observable_arm: ObservableArmState,
    /// `Some(Known(_))` when landed, `Some(Unknown { .. })` when state cannot be observed, `None` when freshly observed `Open`/`Closed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed: Option<EvidenceSlot<LandedEvidence>>,
    /// Evaluated against `landed.landing_commit` and `board_target` (`Unknown` whenever unattested, mismatched, stale, or not landed).
    pub contained: EvidenceSlot<ContainedEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRemovalEvidence {
    pub board_target: EvidenceTarget,
    /// Sorted by canonical `pr_url`; empty when the task has no linked PR yet (NEVER `NotMerged`).
    pub prs: Vec<PrRemovalEvidence>,
    pub verified_in_candidate: EvidenceSlot<VerifiedCandidateEvidence>,
}
```

**Evaluation & freshness rules:**
1. ***Landed* (`crates/ants-proto/src/forge.rs:525, 541`, `crates/ants-proto/src/tasks.rs:458-464`):**
   - Observed from fresh active `FORGE_STATE_BUCKET` (`ForgePullState::Landed`) or `Task.links` (`Link::PullRequest { merged: Some(m) }`).
   - Always shown when a PR landed, **including alongside a recorded candidate**.
   - `landing_commit` takes `ForgePull.merge_sha` or `MergedPull.merge` ONLY. For squash merges, PR `head` is NEVER an ancestor of the landed commit and MUST NEVER be substituted for `landing_commit`; if only `head` is known, `landing_commit` is `None` and `contained` stays `Unknown { LandingCommitUnknown }`.
   - `branch` comes ONLY from fresh bus-forge state (currently `None` in v1 → renders `unknown`, `§6.5`); NEVER copy `BoardTarget.branch` onto `LandedEvidence.branch`.
2. ***Contained* (authorized external attestation bound to active target):**
   - Stored on `_m.id.<M>` via `MilestoneOp::AttestContainment { milestone, board, task, pr_url, landing_commit, target, observed_at, note }` (`manages_board(by, B)` required on write AND verified defensively on read; else `Unknown { AttestationUnauthorized }`).
   - Evaluates to `Known(ContainedEvidence)` **iff** ALL hold:
     (a) `landing_commit` is `Some(c)` and matches `attestation.landing_commit`;
     (b) board `B`'s active target is `Branch { repo, branch, tip_sha: Some(tip_sha), tip_as_of: Some(tip_as_of) }` or `Candidate { version, commit }` and matches `attestation.target` identically (exact `(repo, branch, tip_sha)` for a branch, or exact `(version, commit)` for a candidate);
     (c) **Freshness:** For an immutable `Candidate(version, commit)`, containment does not time-expire while that candidate remains current and uninvalidated (`CandidateInvalidated` / `TargetMismatch` once invalidated or replaced). For a mutable `Branch(repo, branch, tip)`, both `tip_as_of` and `attestation.observed_at` must fall within `BRANCH_TIP_FRESH = 15m` of NATS `server_now` (`0 <= server_now - t < 15m`, tolerating up to `CLOCK_SKEW = 60s` future skew); stale tips or attestations degrade immediately to `Unknown { EvidenceStale }`.
   - Any missing target (`TargetUnset`), unresolved branch tip (`BranchTipUnresolved`), target change (`TargetMismatch`), missing attestation (`AttestationMissing`), or unauthorized attester (`AttestationUnauthorized`) degrades to `Unknown`.
3. ***Verified in candidate*:**
   - Evaluates to `Known(VerifiedCandidateEvidence)` **iff** `B.candidate` is `Some(c)`, `c.invalidated.is_none()`, `c.verified` is `Some(v)` matching exact `(c.version, c.commit)` by `manages_board(by, B)`, and `v.verified_tasks.contains(&task)`.
   - Otherwise `Unknown { CandidateNotPinned | CandidateInvalidated | CandidateUnverified | VerificationUnauthorized | NotNamedInVerification }`, `VerificationUnauthorized` when the verification was recorded by one who no longer acts for the board.
4. **Open PR `observable_arm` (`ForgePull::readiness()`, `crates/ants-proto/src/forge.rs:436-568`, PR #193 `ae459d1c`):**
   - After validating active `Meta` freshness (`now - meta.put_at` in `[0, 5m)`), origin (`pull.base_url == meta.base_url`), key match, and coverage (`meta.covered`, plus `meta.boards_covered` for foreign accounts), read `pull.readiness()`.
   - Preserve independent field-local `Unknown` (`docs/design/forge-waits.md:150-152`): `ForgeArm::Armed` → `Armed`, `ForgeArm::Queued` → `Queued`, `ForgeArm::Unarmed` → `Unarmed { reason: r.unarmed_reason }` (even when `eligibility == Unknown` or `unarmed_reason == Some(Unknown)`), and `ForgeArm::Unknown` / `None` / stale / external / missing → `ObservableArmState::Unknown`.
   - Unobservable arm state ALWAYS shows as `unknown` — NEVER conflated with `"left to do"` (`docs/spec/tasks.md:255`).
5. **Nothing shows code left out (`docs/spec/tasks.md:244-246`):**
   - There is NO `NotMerged`, `NotContained`, or `Excluded` variant anywhere in the wire contract.
   - Containment attests git history (`git merge-base --is-ancestor <landing_commit> <target_sha>`) only: a later revert retains ancestry while potentially undoing the patch (requiring content verification on a rebuilt candidate), and a cherry-pick can introduce the code with no ancestry (`Contained: Unknown`). Neither missing containment, a revert, nor a disarm proves code left out; only candidate verification speaks to what the candidate holds.

### 6.2 Preview Binding (`preview_digest`), Advisory Boundary, and Invalidation

**Canonical `preview_digest` input (`"sha256:<64-hex>"` over canonical JSON):**
Recomputed live at apply time inside the keeper's `TASKS_BUCKET` `view.upto` CAS from `View` + fresh `FORGE_STATE_BUCKET`, across all three removal entry points (`RemoveTasks`, `Leave` with scoped tasks, and `Closed { duplicate_of }` Case 3):

```rust
struct PreviewDigestInput {
    schema_version: u32,                // 1
    milestone: MilestoneId,
    milestone_seq: u64,                 // _m.id.<M> key seq (NOT colony-wide log_seq)
    phase: MilestonePhase,
    request_exclusion: bool,            // binds exclusion intent to the approval
    boards: Vec<PreviewBoardDigest>,    // sorted by BoardPrefix:
    //   board, active_target (full unredacted EvidenceTarget incl. repo/branch/tip.{sha,as_of} or candidate.{version,commit}),
    //   candidate_recorded_seq: Option<u64>, candidate_verified_seq: Option<u64>,
    //   candidate_invalidated_seq: Option<u64>,
    //   approval_required: bool, candidate_decision_required: bool, candidate_invalidation: bool
    tasks: Vec<PreviewTaskDigest>,      // sorted by TaskId:
    //   task, task_seq, work_state, was_blocker,
    //   affected_dependents: Vec<(TaskId, u64)>, // sorted: explicit Blocks(task) + open task.parents() w/ graph_seq
    //   verified_in_candidate: VerifiedDigest,   // Known(version, commit, verified_by, observed_at) | Unknown(reason)
    //   prs: Vec<PreviewPrDigest>,               // sorted by canonical pr_url:
    //     (pr_url, pr_state, head, observable_arm,
    //      landed: Option<LandedDigest { status, repo, branch, landing_commit, source, unknown_reason }>,
    //      contained: ContainedDigest { status, landing_commit, target, attested_by, observed_at, unknown_reason })
}
```

**Explicit Material (Bound) vs. Advisory (Unbound) Classification:**

| Category | Fields | Behavior if changed between preview and apply |
|---|---|---|
| **Bound (Material)** | `milestone`, `milestone_seq`, `phase`, `request_exclusion`; per-board `active_target` (`repo`, `branch`, `tip.{sha, as_of}`, `candidate.{version, commit}`), `candidate_{recorded,verified,invalidated}_seq`, approval/decision/invalidation requirements; per-task `task_seq`, `work_state`, `was_blocker`, `affected_dependents` (`Blocks` + `task.parents()` with `graph_seq`), `verified_in_candidate` status/binding, per-PR `pr_state`, `head`, `observable_arm`, `landed` (status, `repo`, `branch`, `landing_commit`, `source`, unknown reason), `contained` (status, `landing_commit`, `target`, `attested_by`, `observed_at`, unknown reason) — including transitions between fresh and stale (`< 5m` ↔ `>= 5m` or `< 15m` ↔ `>= 15m`) | **Refuses apply** with `TaskRefusal::RemovalPreviewInvalidated { milestone, reasons }` (`docs/spec/tasks.md:247-249`). Client must fetch a fresh `RemovalPreview` and obtain a fresh explicit approval. |
| **Advisory (Unbound)** | Response `as_of` wall clock; colony-global `log_seq` (edits to unrelated boards, tasks, or milestones); `ForgeMeta.{put_at, covered, boards_covered}` advancing while freshness stays valid and all bound PR fields remain identical; `ForgePull.{at, blockers, reviews, merge_readiness.eligibility, merge_readiness.episode}` (not rendered in removal preview); deterministic presentation warning strings | Does **not** invalidate `preview_digest`, preventing spurious refusals on benign background heartbeats or unrelated colony traffic. |

- **Redaction on refusal:** For any changed item on a board where `!scope.can_read(board)`, `RemovalPreviewInvalidated.reasons` emits `PreviewInvalidationReason::RestrictedBoardChanged { board }` — never naming tasks, PR URLs, targets, or evidence details. `preview_digest` itself always binds the full unredacted state internally so a restricted board change still invalidates the preview.
- **Duplicate close (`Closed { duplicate_of }` Case 3):** When `D` is in milestone `M` and `original` is in another milestone or on a non-participating board, `Closed` MUST include `removal_preview_digest`, `request_exclusion`, and `approval`/`candidate_decision` when required; missing or stale digest returns `RemovalPreviewRequired` / `RemovalPreviewInvalidated`.

### 6.3 Disarm Authority, Resolution (`ObservedDisarmed` vs `AcceptedRisk`), and Anthub Cancel Semantics

**Anthub cancel contract reality (`hub-m77` audit of Anthub `26cd72e7`):**
- Disarming auto-merge (`anthub -R ACCOUNT/REPO pr merge N --cancel`) stays strictly an external forge action executed by an actor with separate forge write authority.
- Anthub's cancel serializes with landing (if landing wins, cancel conflicts) and suppresses auto-arm, **but lacks expected-head / arm-revision preconditions and lacks a durable hold against later re-arm**.
- Therefore: (1) a successful cancel only describes the queue state observed at that instant — never candidate contents and never a permanent hold; (2) live `ObservableArmState::Unarmed { reason: Some(Cancelled | Disarmed) }` on `FORGE_STATE_BUCKET` is displayed as live bus evidence ONLY and **never** auto-resolves a pending disarm without an authorized actor's recorded `ResolveDisarm`.

**Disarm state & resolution types:**

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisarmTrigger {
    RemovalRequestedExclusion,
    LateLinkedPr,
    ReArmedOnForge { arm: ObservableArmState },
    HeadChanged {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        old_head: Option<String>,
        new_head: String,
    },
}

/// Recorded observation that the exact PR at the exact head was seen disarmed on the forge.
/// Does NOT prove exclusion or create a durable forge hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisarmObservation {
    pub pr_url: String,
    pub head: String,               // required 40-hex `is_commit_sha`
    pub by: UserId,                 // `manages_board(by, task.board)`
    pub observed_at: DateTime<Utc>, // strict RFC 3339 UTC
    pub recorded_at: DateTime<Utc>, // NATS server clock
    pub reason: String,             // non-empty, <= MAX_TASK_REASON
}

/// Explicit authorized risk decision accepting the outstanding disarm risk without observed disarm.
/// Shown strictly apart from `DisarmObservation`; does NOT prove exclusion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisarmAcceptedRisk {
    pub pr_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_at_decision: Option<String>, // exact head if known when decided; any later head change reopens
    pub arm_at_decision: ObservableArmState, // recorded at decision time for audit & initial observed-edge state
    pub by: UserId,                       // `manages_board(by, task.board)`
    pub decided_at: DateTime<Utc>,        // NATS server clock
    pub reason: String,                   // non-empty, <= MAX_TASK_REASON
}

/// Persisted observed-edge arm baseline tracked since the most recent `DisarmResolution`.
/// `Unknown` or stale gaps NEVER overwrite this field (they neither make nor break a re-arm edge).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnownArmBaseline {
    Unarmed,
    ArmedOrQueued,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisarmResolution {
    ObservedDisarmed(DisarmObservation),
    AcceptedRisk(DisarmAcceptedRisk),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DisarmStatus {
    Pending {
        since: DateTime<Utc>,
        trigger: DisarmTrigger,
    },
    Resolved {
        resolution: DisarmResolution,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutstandingDisarm {
    pub removal_seq: u64,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub pr_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_head: Option<String>,
    pub observable_arm: ObservableArmState,
    pub status: DisarmStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<DisarmResolution>, // prior resolutions superseded by re-arm or head change
}
```

**Authority & validation rules for `MilestoneOp::ResolveDisarm` (`docs/spec/tasks.md:263-265`):**
1. **Who may resolve:** Only an actor satisfying `manages_board(by, task.board)` (`by.is_human() || directory.manages(ant, &board.team)`). Refused (`NotAllowed`) for non-lead ants, other-board leads, web devices, and webhooks. Permitted in **any** milestone phase, including `Complete`, while the watched PR remains `Active`.
2. **Terminal guards:** Refused with `PullAlreadyClosed` or `PullAlreadyLanded` if the watched PR already reached a terminal state.
3. **`ObservedDisarmed` guards:**
   - `head` MUST pass `is_commit_sha`; `reason` MUST be non-empty (`<= MAX_TASK_REASON`).
   - If the keeper holds a **fresh active bus-forge** `ForgePull.head` and `head != live_head`: refused with `TaskRefusal::DisarmHeadMismatch { expected: live_head, got: head }`. When no fresh bus-forge head exists (external host, stale meta, missing pull, or no forge), the actor's observed 40-hex `head` is accepted, `WatchedPr.last_head` updates to `Some(head)`, and the head update is recorded in the audit event rather than refusing a valid observation of a newer head.
   - If fresh active `FORGE_STATE_BUCKET` affirmatively reports `ForgeArm::Armed | Queued` for `(pr_url, head)`: refused with `TaskRefusal::DisarmContradictsForge { arm }` (the actor must disarm on the forge first or record `AcceptedRisk`). Permitted when bus reports `Unarmed` or `Unknown` (external/stale/no forge).
   - Initializes `WatchedPr.arm_since_resolution = Some(KnownArmBaseline::Unarmed)` (the observation itself establishes unarmed).
   - Sets `WatchedPr.last_head = Some(head)`, the head it resolved at, whether or not a fresh bus head exists (`RemovalDisarmResolved` carries it), so the next fresh observation at that head reopens nothing.
4. **`AcceptedRisk` guards:**
   - `reason` MUST be non-empty (`<= MAX_TASK_REASON`). Allowed regardless of live `observable_arm`, recording `head_at_decision` (current known head if any) and `arm_at_decision` (current `observable_arm`).
   - Initializes `WatchedPr.arm_since_resolution`: `Some(KnownArmBaseline::Unarmed)` if fresh `Unarmed`, `Some(KnownArmBaseline::ArmedOrQueued)` if fresh `Armed | Queued`, or `None` if `Unknown` / stale.
   - `head_at_decision` is the fresh bus-forge `ForgePull.head` when one exists, else `WatchedPr.last_head`; when it is `Some`, `WatchedPr.last_head` is set to it (the head it resolved at).
5. **Reopen semantics (`docs/spec/tasks.md:267`) — exact observed-edge rule & trigger precedence:**
   - **Observation baseline (every disarm state):** `last_head` and `last_arm` follow every fresh `Open` observation of an `Active` watched PR whatever its `disarm` (`Pending`, `Resolved`, or `None` for a scope-only removal): `last_head = Some(pull.head)`, `last_arm = pull.readiness()`. A change of either appends `MilestoneEvent::RemovalPrObserved { removal_seq, pr_url, head, arm, at }`; an observation equal to the stored pair appends nothing, so heartbeats write nothing. While `Pending`, an observation only moves the baseline (it opens nothing and leaves `arm_since_resolution = None`). A head pushed while `Pending` is therefore the baseline before any resolution, and the resolution (#3, #4) sets it again to the head it resolved at: the next fresh tick at that head does not reopen.
   - **Head change (highest precedence):** Any **new head** (`pull.head != last_head`) observed on an `Active` watched PR while `disarm` is `Resolved` (`ObservedDisarmed` **or** `AcceptedRisk`) ALWAYS reopens `disarm` to `Pending { trigger: HeadChanged { old_head, new_head } }` (moving the superseded resolution into `disarm_history`, updating `last_head`, `last_arm`, and clearing `arm_since_resolution = None`). If a single fresh observation sees BOTH a new `head` AND `Armed | Queued`, **`HeadChanged` wins** as `DisarmTrigger` (and `last_arm` still reflects the live arm state).
   - **Re-arm (observed edge using `arm_since_resolution`):** `Armed` and `Queued` form one armed class (`ArmedOrQueued`; transitioning `Armed -> Queued` at the same head is NOT a re-arm). On a fresh `Open` observation at the unchanged head while `disarm` is `Resolved` (`ObservedDisarmed` **or** `AcceptedRisk`):
     - Fresh `Unarmed` sets `arm_since_resolution = Some(KnownArmBaseline::Unarmed)` (and updates `last_arm`).
     - Fresh `Armed | Queued`: if `arm_since_resolution == Some(KnownArmBaseline::Unarmed)`, **reopens** `disarm` to `Pending { trigger: ReArmedOnForge { arm } }` (moving the prior resolution into `disarm_history` and clearing `arm_since_resolution = None`). Otherwise (e.g. `AcceptedRisk` taken while `Armed | Queued` or `Unknown` with no intervening fresh `Unarmed`), sets `arm_since_resolution = Some(KnownArmBaseline::ArmedOrQueued)` without reopening — so an `AcceptedRisk` on an already-armed PR does not spin-reopen, **yet** `Armed -> Unarmed -> Armed` at the same head DOES reopen!
     - **`Unknown` or stale gaps:** Update `last_arm = ObservableArmState::Unknown` for live display, but leave `arm_since_resolution` **unchanged** — `Unknown` and stale gaps neither make nor break a re-arm edge (e.g. `Armed -> Unarmed -> Unknown(stale) -> Armed` still reopens; `Armed -> Unknown(stale) -> Armed` does not falsely reopen).
   - Every resolution and reopen appends an immutable `MilestoneEvent` on `_m.id.<M>`.

### 6.4 Durable Removal Exposure, Pre-PR Tracking, and Reconciliation Through `Complete`

**Honest concurrency boundary:** `DirectKv::append` fences **only `TASKS_BUCKET`**, NOT `FORGE_STATE_BUCKET`. Therefore `preview_digest` rejects every change already observable at apply time, while durable `RemovalExposure` records handle every race arriving after apply — before AND after `Complete`.

**Always persist `RemovalExposure` — even before any PR exists:**
Whenever a removal (`RemoveTasks`, `Leave`, or duplicate-close Case 3) commits while `M.phase != Complete`, `_m.id.<M>` appends an immutable `RemovalRecord` (`§7.1` G4: the evidence evaluated for the bound `preview_digest`, frozen at apply) AND creates a `RemovalExposure` for **every removed task**, including tasks with **zero** linked PRs (`NotStarted` / `UnderWay`):

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchOrigin {
    AtRemoval,
    LinkedBeforeComplete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WatchedPrState {
    Active,
    ClosedWithoutLanding { at: DateTime<Utc> },
    Landed {
        at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merge_sha: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchedPr {
    pub pr_url: String,
    pub origin: WatchOrigin,
    pub joined_seq: u64,
    pub watch_state: WatchedPrState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_head: Option<String>,
    pub last_arm: ObservableArmState,
    /// Persisted observed-edge baseline since the current `DisarmStatus::Resolved` (§6.3 #5).
    /// `None` while `Pending` or when `AcceptedRisk` was recorded under `Unknown` with no fresh observation yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arm_since_resolution: Option<KnownArmBaseline>,
    /// `Some(_)` iff `exposure.request_exclusion == true` (retains its last `DisarmStatus` on terminal
    /// `ClosedWithoutLanding` / `Landed` watches for auditability); `None` for scope-only removals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disarm: Option<DisarmStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disarm_history: Vec<DisarmResolution>,
}

/// Durable pre-`Complete` link queue entry stored on `Task::pending_removal_watches` (`<T.key()>`),
/// flushed by `reconcile_pending()` into `_m.id.<M>` before `Complete`, `decide()`, or `answer_read()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRemovalWatch {
    pub milestone: MilestoneId,
    pub removal_seq: u64,
    pub pr_url: String,
    pub link_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<MergedPull>,
}

/// Durable record of a watched PR landing after removal apply (before or after `Complete`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateMergeObserved {
    pub pr_url: String,
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    pub observed_at: DateTime<Utc>,
    pub post_completion: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LateMergeAction {
    ScopeOnlyAck,
    CreateRevertTasks,
    CreateFeatureDisableTask,
}

/// Authorized board-actor resolution recorded via `MilestoneOp::ResolveLateMerge` (any phase, `Complete` included).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateMergeResolution {
    pub by: UserId,
    pub at: DateTime<Utc>,
    pub action: LateMergeAction,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_tasks: Vec<TaskId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovalExposure {
    pub removal_seq: u64,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub request_exclusion: bool,
    pub removed_at_seq: u64,
    /// Keyed by canonical `pr_url`; may start empty for pre-PR tasks and grow on pre-`Complete` links.
    pub watched_prs: BTreeMap<String, WatchedPr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub late_merges: Vec<LateMergeObserved>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_merge_decision: Option<LateMergeResolution>,
}
```

**State transitions (all `TASKS_BUCKET` CAS on `view.upto`, append-only audit trail):**
1. **Apply removal (`T1`):** Verify `preview_digest`; append `RemovalRecord` + `RemovalExposure` per removed task (attaching any already-linked open/unknown PRs with `origin: AtRemoval`, initializing `disarm: Some(Pending { trigger: RemovalRequestedExclusion })` when `request_exclusion == true`); invalidate board `B`'s pinned candidate if `candidate.recorded_seq < removal_seq`; persist `PendingOp::CreateFollowUps` if revert/disable tasks requested.
2. **Pre-`Complete` vs post-`Complete` PR links (`T2`, `docs/spec/tasks.md:268-270`):**
   - `View` maintains an in-memory reverse index `removed_exposures: HashMap<TaskId, Vec<(MilestoneId, u64)>>` rebuilt on `View::start`.
   - When `TaskChange::Linked { link: Link::PullRequest { url, merged, .. } }` commits on `<T.key()>` at `link_seq`:
     - For every `(M, removal_seq)` where `M.completed_seq.is_none()` (`M.phase != Complete`) and canonical `pr_url` is not yet in `watched_prs`, `<T.key()>` stores durable `PendingRemovalWatch` and `reconcile_pending()` appends idempotent `MilestoneEvent::RemovalPrWatchAdded` to `_m.id.<M>` (`origin: LinkedBeforeComplete`). If `merged.is_some()`, immediately transitions via `T5` (`RemovalLateMergeObserved`); else if `request_exclusion`, initializes `disarm: Some(Pending { trigger: LateLinkedPr })`.
     - If `M.completed_seq.is_some()` (`link_seq >= completed_seq`), `M` ignores the link completely — it belongs to whichever later milestone owns the task.
     - As built (`ants-nu3.8.4`, `keeper/watches.rs`): every writer of a `Linked` record (a request's `decide()`, the forge's `link_forge`) adds the entries in the same write; no `View` index is kept, the milestones' exposures are scanned. A link recording a merge on a pull request already waiting fills the entry's `merged`. `reconcile_pending()`, after each catch-up of its view and so before each pending operation and before it returns, appends one `_m.id.<M>` record per step (`RemovalPrWatchAdded`, then the `RemovalLateMergeObserved` a `merged` link calls for, through `watch_changes`), each checked against the milestone first, and then clears the list on `<T.key()>` with a keeper `TaskChange::Noted` naming each pull request and where it went. An entry whose milestone completed before `link_seq`, or whose milestone or removal is gone, is cleared and named as not watched. The record that adds or clears the entries is the event's replay but for `pending_removal_watches`, which a task's replay check ignores (`TaskRecord::matches_replay`). A link recording a merge on a pull request a removal already watches, its landing not recorded yet, adds an entry too, so the landing reaches the milestone before a `complete` decided after it. Settling and the pending operations share one cap of reconciling writes per call, which fails retryably when it leaves entries, so no `complete` is decided before every earlier link joined. The exception is a task the log refuses (gone, or its record no longer taking the clear): its entries stay, each request warns of it, and `complete` is decided past it rather than every request of the keeper waiting on it. A task or milestone whose last record is unreadable is written over by neither settling nor reconciling, which would act on its earlier readable record: its entries stay and are warned of, and its watches wait, until a readable record is stored.
   - Because `reconcile_pending()` runs **before** `MilestoneOp::Complete`, `decide()`, and `answer_read()`, a keeper crash between `<T.key()>` and `_m.id.<M>` always finishes attaching pre-`Complete` links deterministically before `Complete` can commit.
3. **Resolve disarm (`T3`):** `MilestoneOp::ResolveDisarm` (`§6.3`), permitted in any phase while `watch_state == Active`.
4. **Continuous reconciliation (`T4`, `keeper/forge/waits.rs` + `Keeper::repair()` across ALL phases, `Complete` included):**
   For every `WatchedPr` with `watch_state` `Active` or `ClosedWithoutLanding` (a closed pull request can be reopened or land) under fresh active `FORGE_STATE_BUCKET` (valid origin, `now - meta.put_at` in `[0, 5m)`, applicable `covered`/`boards_covered`):
   - `ForgePullState::Closed` (not landed) → on an `Active` watch, append idempotent `MilestoneEvent::RemovalPrClosed`; on a `ClosedWithoutLanding` one, nothing (`watch_state = ClosedWithoutLanding`, audit history retained). The watch waits rather than ends, as a closed pull request can be reopened: a later fresh `Open` appends `RemovalPrObserved`, which returns it to `Active` (opening `Pending { RemovalRequestedExclusion }` when the removal asked for exclusion and the pull request, closed at the removal, had no disarm), and a later `Landed` records the late landing (T5). For a `Resolved` disarm the close sets `arm_since_resolution = Some(Unarmed)` (a closed pull request cannot merge), so `Armed | Queued` after the reopen reopens the disarm as `ReArmedOnForge`.
   - Watch keys are the forge-independent canonical URL (`ORIGIN/ACCOUNT/REPO#N` for that form or a `/pull[s]/N` page on an origin a bus forge may have, any other URL as named), and an observation is matched to its watch by canonical form, so a removal applied before the forge announced itself keeps its watches after the keeper rewrites the task's links.
   - `ForgePullState::Open` → evaluate `pull.head` and `pull.readiness()` (`ObservableArmState`), moving `last_head` / `last_arm` in every disarm state (`RemovalPrObserved`, `§6.3` #5). If `request_exclusion` and disarm reopen condition holds (`§6.3` #5: new `head` or new `Armed`/`Queued`), append idempotent `MilestoneEvent::RemovalDisarmReopened`, returning `disarm` to `Pending`, preserving prior resolution in `disarm_history`, and emitting one deduped notice to board `B`'s lead (keyed in `FORGE_CURSORS_BUCKET`).
   - `ForgePullState::Landed` → `T5`.
   - Missing / stale (`>= 5m`) / external host / `ForgeArm::Unknown` → stays `Active`, `last_arm = Unknown`, NEVER clears `Pending`, NEVER falsely reopens, NEVER closes the watch.
   - A landing the task's own link records (`Link::PullRequest { merged: Some(_) }`, canonical URL matched) is observed as `Landed` (`repo` from the URL, `head` and `merge_sha` from the link) whenever the bus forge does not show it landed, so a late landing on a forge the bus does not follow, or a merge recorded after `Complete`, still reaches `T5`. A landing the bus forge shows without its `merge_sha` takes the one such a link records, as the forge's evidence does.
   - As built: `Keeper::repair()` reads the bus forge only when a watch is left to follow (not `Landed` with its `merge_sha` known), and each pass of the forge waits reconciles against the state it holds, by the server's clock. One record is appended per write under `view.upto` CAS, and the next is judged on the view caught up. When one observation makes both `RemovalPrObserved` and `RemovalDisarmReopened`, the reopen is appended first: a keeper stopped between the two then finds the reopen made and records the observation, where the other order would leave the new head the baseline and lose the reopen. The folded state is the same either way.
5. **Late landing (`T5`, `RemovalLateMergeObserved`):** Idempotent by `(removal_seq, pr_url)` on `_m.id.<M>` (a pull request lands once), permitted in **every** phase (also triggered if `TaskChange::Linked { merged: Some(_) }` arrives on a watched PR):
   - **Landing commit learned later:** The first observation may lack the merge commit (`MergedPull.merge` and `ForgePull.merge_sha` are both optional). A later observation of the same landing, by either trigger, carrying `merge_sha` while the stored one is `None` appends `MilestoneEvent::RemovalLandingCommitLearned { removal_seq, pr_url, merge_sha, at }`, which fills `WatchedPrState::Landed.merge_sha` and `LateMergeObserved.merge_sha` (so `LateMergeWarning.merge_sha` and `LandedEvidence.landing_commit` follow) and does nothing else: no second candidate invalidation, warning, or lead notice. A `merge_sha` differing from a stored `Some` is not recorded; the keeper logs it.
   - **Before `Complete`:** Sets `watch_state = Landed`, automatically invalidates `B.candidate` (`candidate.invalidated = Some(...)`, making `B` and `M` `ready: false`), surfaces merged-work choices (`ResolveLateMerge`: `ScopeOnlyAck | CreateRevertTasks | CreateFeatureDisableTask`), and emits one deduped notice to `B`'s lead.
   - **After `Complete` (`docs/spec/tasks.md:271-272`):** Sets `watch_state = Landed`, keeps `M.phase == Complete` (**never** reopens `M`, **never** alters focus, **never** mutates `B`'s finished candidate record or sets `candidate.invalidated`, and **never** conflates with pre-completion readiness gates), sets `post_completion_exposure: true` and appends `LateMergeWarning { post_completion: true, .. }` to `MilestoneSnapshot.post_completion_warnings` shown alongside the finished milestone record, emits one deduped notice to `B`'s lead, and permits `ResolveLateMerge` by `manages_board(by, B)` in `Complete` (never erasing audit history).

**Implementation ownership boundary (`ants-nu3.8` vs `ants-nu3.8.1`):**
- **`ants-nu3.8` (`ganondorf-tasks`) owns:** `_m.id.<M>` schema & `Milestone::fold` (`BoardTarget`, `ContainmentAttestation`, `RemovalRecord`, `RemovalExposure`, `WatchedPr`, `DisarmStatus`, `completed_seq`), `Task::pending_removal_watches` + `reconcile_pending()`, `MilestoneOp` CAS + rights (`SetBoardTarget`, `RecordBranchTip`, `AttestContainment`, `RemoveTasks`, `ResolveDisarm`, `ResolveLateMerge`), board readiness & candidate invalidation, `StoredOutcome` replay, and `answer_read()` redaction (`ReadScope`). Consumes a pure `RemovalEvidenceProvider` trait.
- **`ants-nu3.8.1` (`ganondorf-upgrades`) owns:** `keeper/forge/evidence.rs` (implementing `RemovalEvidenceProvider`: evaluates 3-part evidence + `ObservableArmState` from `View` + `FORGE_STATE_BUCKET` + `BoardTarget` + `ContainmentAttestation`, and computes canonical `PreviewDigestInput` / `preview_digest`) plus the watcher/reconciler in `keeper/forge/waits.rs` and `Keeper::repair()` (driving `T4`/`T5` idempotent appends through `.8`'s keeper write seam and deduped `FORGE_CURSORS_BUCKET` lead notices).

**The two seams (`ants-daemon`, crate-private):** `.8.1` declares and implements the provider in `tasks/keeper/forge/evidence.rs` (landed with `.8.1`'s first part, before `.8` started), `.8` declares the write seam in `tasks/keeper/milestone.rs`, and `.8.1` calls it from `keeper/forge/waits.rs` and `Keeper::repair()`. The rules of which records an observation makes (§6.3 #5, §6.4 T4/T5) are `.8.1`'s pure `watch_changes`, which `sign_watch` calls, so they live in one place. Each side builds and tests against the other through these signatures alone (`.8` with a fixed-table provider, `.8.1` against milestones built through the fold).

```rust
/// The bus forge as one decision or pass reads it: the follower's `forge::state::State` (none while no forge
/// announced) and the NATS server's time all freshness is judged against. Its fields are private to
/// `keeper::forge`: `.8` takes one per decision (`Keeper::forge_view(now)`, with `.8.1`'s `Keeper::set_forge_state`)
/// and passes the same view to every provider call of that decision.
pub(in crate::tasks::keeper) struct ForgeView<'a> { /* state: Option<&'a State>, now: DateTime<Utc> */ }

/// One watched pull as a fresh read of the bus forge shows it (`§6.1` rule 4: active meta `< 5m`, origin, key,
/// coverage); anything else is `Unobservable`.
pub(in crate::tasks::keeper) enum PullObservation {
    Open { head: String, arm: ObservableArmState, observed_at: DateTime<Utc> },
    Closed { observed_at: DateTime<Utc> },
    /// `repo`: `BASE/ACCOUNT/REPO`, the account as the forge names it now.
    Landed { repo: String, head: Option<String>, merge_sha: Option<String>, branch: Option<String>, observed_at: DateTime<Utc> },
    /// `NoForgeOnBus | ForgeStale | ExternalForgeHost | PullMissingFromForgeState`.
    Unobservable { reason: EvidenceUnknownReason },
}

/// One task a preview removes: its record's sequence and its open dependents (`Blocks` on it, children), each with
/// its record's sequence, as `.8`'s view holds them.
pub(in crate::tasks::keeper) struct DigestTask<'a> { pub task: &'a Task, pub task_seq: u64, pub dependents: Vec<(TaskId, u64)> }

/// Pure: no I/O, no clock but the view's, no writes. `.8` calls it inside `decide()` (preview at apply) and
/// `answer_read()` under the keeper's state lock, so evidence, digest and the CAS append all see the same `view.upto`.
/// Results are unredacted; `.8`'s `RedactingProjector` redacts them per `ReadScope`. `Evidence { acts_for }`
/// implements it, `acts_for(user, board)` asked again at each read (`manages_board`).
pub(in crate::tasks::keeper) trait RemovalEvidenceProvider {
    /// `§6.1` rule 4 for one pull URL (in its forge-independent canonical form).
    fn observe(&self, forge: &ForgeView<'_>, pr_url: &str) -> PullObservation;
    /// `§6.1` three-part evidence of `task` against `board`'s active target in `milestone`.
    fn task_evidence(&self, forge: &ForgeView<'_>, milestone: &Milestone, board: &BoardPrefix, task: &Task)
        -> TaskRemovalEvidence;
    /// `§6.2` canonical input of removing `tasks` from `milestone`, and its `"sha256:<64-hex>"` digest.
    fn preview_digest(&self, forge: &ForgeView<'_>, milestone: &Milestone, tasks: &[DigestTask<'_>],
        request_exclusion: bool) -> (PreviewDigestInput, String);
}

/// Where a task's work stands, from its evidence: `Candidate > Merged > OpenPr` (open, or unobservable and not landed)
/// `> Active` (an attempt) `> NotStarted`.
pub(in crate::tasks::keeper) fn work_state(task: &Task, evidence: &TaskRemovalEvidence) -> RemovalWorkState;

/// What `.8.1` saw of one watched pull.
pub(in crate::tasks::keeper) struct WatchObservation {
    pub milestone: MilestoneId,
    pub removal_seq: u64,
    pub task: TaskId,
    pub pr_url: String,              // canonical; a key of `RemovalExposure.watched_prs`
    pub seen: PullObservation,       // `Unobservable` only moves `last_arm` to `Unknown` (`RemovalPrObserved { head: None, .. }` keeps `last_head`)
}

/// The records `seen` makes on `milestone`, in order (`RemovalPrObserved` before `RemovalDisarmReopened`); empty when
/// it holds them already; `None` when it has no such watch.
pub(in crate::tasks::keeper) fn watch_changes(milestone: &Milestone, seen: &WatchObservation, at: DateTime<Utc>)
    -> Option<Vec<MilestoneChange>>;

pub(crate) enum WatchSigned {
    /// Appended to `_m.id.<M>` at `seq`.
    Stored { seq: u64 },
    /// Nothing to append: `_m.id.<M>` already holds this observation (replay after restart, heartbeat).
    Unchanged,
    /// Another write to `TASKS_BUCKET` came first; the view caught up. Observe again and call again.
    Raced,
    /// No such milestone, removal or watch, or the watch is no longer `Active`.
    Refused,
}

impl Keeper {
    /// `T4` and `T5` for one watched pull: `watch_changes` against the milestone its `view` holds, appended like
    /// `Keeper::sign` under `view.upto` CAS.
    pub(crate) async fn sign_watch(&self, view: &mut View, seen: WatchObservation) -> Result<WatchSigned>;
}
```

As built (`ants-nu3.8.4`): the write seam is `keeper/watches.rs`, with no `sign_watch`, `WatchSigned`, `Keeper::set_forge_state` or `Keeper::forge_view`. `Keeper::reconcile_watches(view, &ForgeView)` takes the forge as the caller read it (the forge waits' pass its follower's `State`, `Keeper::repair()` a `BusForge` read then), and `next_watch_write` makes the first record `watch_changes` calls for, against the milestone the view holds. Each record is appended under `view.upto` CAS, and the view caught up before the next is judged, so a write lost to another keeper's (`Raced`) is judged again, a record held already (`Unchanged`) is not made and a watch not held (`Refused`) makes none.

- **What the digest binds:** `milestone_seq` binds every record of `_m.id.<M>` (targets, tips, candidates, attestations, verifications, freeze, scope), so the per-board approval, decision and invalidation flags, functions of it and of the bound work states, are not repeated. A landing's bus observation time (`LandedEvidence.observed_at` from `meta.covered`) is left out, as heartbeats move it.
- **A landing known only from the task's link:** `Task` keeps no time per link, so `LandedEvidence.observed_at` for `TaskLogLink` is the task's `updated_at`, no earlier than the link; `.8`, which reads the task's history, may pass the link's own time instead.
- **The fenced phase is `.8`'s, never passed in:** `sign_watch` reads `M.phase` / `M.completed_seq` from the `view` it appends against and derives every event from it (`RemovalPrObserved`, `RemovalDisarmReopened`, `RemovalPrClosed`, `RemovalLateMergeObserved { post_completion }`, `RemovalLandingCommitLearned`). A `Complete` committed after `.8.1`'s read moves `view.upto`, so the append fails with `Raced`; after catch-up the retried call classifies the landing as post-`Complete`. `.8`'s own `T5` trigger (`TaskChange::Linked { merged: Some(_) }` through `reconcile_pending()`) builds a `PullObservation::Landed` and goes through the same decision.
- **Lead notices are derived from state, not from the return value:** `.8.1` keys each notice in `FORGE_CURSORS_BUCKET` by `(milestone, removal_seq, pr_url, n)`, `n` the reopen's index in `disarm_history` or `landed` for a late merge, and `Keeper::repair()` sends those whose key is missing. A crash between `Stored` and the notice therefore sends it once on restart, and a replay that returns `Unchanged` sends nothing twice.
  As built (`ants-nu3.8.4`): the key is `removal_notice.<M>.<removal_seq>.<T>.<24 hex of sha256(pr_url)>.<n|landed>`, naming the task since the tasks one `RemoveTasks` removes share its `removal_seq`, written once the notice is sent; the notice goes from the keeper to the lead of `B`'s team (its owner when no team above has a lead) on `B`'s notice thread, under an id derived from the key, so of two keepers sending it at once the stream keeps one. Delivery is at least once, as for the forge's notices (`send_notice`): a keeper stopped between the publish and the cursor's write that restarts more than `DUPLICATE_WINDOW` (24h) later, after another message reached the same inbox, sends the notice again under the same id. The forge waits' pass sends them too.

**Required `ants-nu3.8.1` isolation test matrix:**
1. **Same ref across repos & account renames:** `quang/ants#12` vs `other/ants#12`, `quang/ants:main` vs `quang/anthub:main`, and active-source `State::resolve_account` rename — zero cross-repo leakage.
2. **Moved branch tip vs pinned candidate SHA:** Containment attested for `(repo, main, tip1)` degrades to `Unknown { TargetMismatch }` when tip moves to `tip2`, `Unknown { EvidenceStale }` at `>= 15m`, and `Unknown { TargetMismatch }` when candidate `(version, sha_c)` is recorded (while `landed` remains visible beside the candidate); new authorized attestation for `(version, sha_c)` restores `Contained` without time expiry.
3. **Squash, revert, and cherry-pick:** Squash (`head != merge_sha`) binds `landing_commit == merge_sha` and rejects `head`-only containment attestation; revert retains `landed`/`contained` history and requires rebuilt candidate verification (never claims exclusion); cherry-pick with no ancestry shows `contained: Unknown` (never `Excluded`).
4. **Denied reads (`WebRestricted`):** Restricted web viewer sees `EvidenceTarget::Restricted`, `RemovalPreviewItem::Redacted { evidence: Unknown { reason: None } }`, `PreviewInvalidationReason::RestrictedBoardChanged`, and redacted exposure counts with zero task/PR/repo/SHA/actor/reason leakage.
5. **Preview-to-apply invalidation vs advisory ticks:** Mutating any bound field (`request_exclusion`, `BoardTarget`/tip, candidate, `Task`, incoming `Blocks`/`ParentChild` dep, PR `state`/`head`/`merge_sha`/`arm`, containment attestation, or candidate verification) refuses with `RemovalPreviewInvalidated`; advancing `ForgeMeta.{put_at, covered}` within `< 5m` or editing an unrelated board/task succeeds with the original `preview_digest`.
6. **Anthub cancel racing landing, re-arm, and head change:** Landing wins before apply/resolve → `RemovalPreviewInvalidated` / `PullAlreadyLanded`; KV `Unarmed(Cancelled)` alone leaves disarm `Pending`; `ObservedDisarmed` followed by `Armed`/`Queued` or new `head` appends `RemovalDisarmReopened` with preserved `disarm_history` and one deduped notice (`HeadChanged` winning when both a new head and `Armed`/`Queued` arrive in one read); on an external/stale forge with no fresh bus head, `ObservedDisarmed` accepts the actor's newer 40-hex `head` and updates `last_head`; `AcceptedRisk` taken while `Armed` does not spin-reopen on `Armed -> Armed`, `Armed -> Queued`, or `Armed -> Unknown(stale) -> Armed`, **but DOES reopen** on `Armed -> Unarmed -> Armed`, `Armed -> Unarmed -> Unknown(stale) -> Armed`, or any new `head`; a new head pushed while disarm is `Pending` appends `RemovalPrObserved` (no reopen), then `ResolveDisarm` (`ObservedDisarmed` at that head, and `AcceptedRisk` under both fresh and stale bus state) sets `last_head` to it, and the next fresh tick at that head appends no `RemovalDisarmReopened`.
7. **Authority denial & uncertain bus state:** Non-lead ant, other-board lead, web device, and webhook refused (`NotAllowed`) on `SetBoardTarget`, `RecordBranchTip`, `AttestContainment`, `ResolveDisarm`, `ResolveLateMerge`; missing bucket, stale meta (`>= 5m`), external host, missing pull key, malformed readiness, or `ForgePull` with `eligibility: Unknown` + `arm: Armed` / `arm: Unknown` preserve field-local `Unknown` (`ae459d1c`) and never clear or falsely reopen disarms.
8. **Retry after interruption / restart:** Crash mid `CreateFollowUps` + retry same `request.id` replays identical `MilestoneApplied` with zero duplicate tasks; crash after `TaskChange::Linked` before `RemovalPrWatchAdded` (and before `Complete`) recovers deterministically via `reconcile_pending()`; restart during `waits.rs` late-merge/reopen pass produces zero duplicate `_m.id.<M>` events or lead notices.
   As built (`ants-ora`): `keeper/tests/watches.rs` stops a keeper after a reopen's or a late landing's record and
   before its notice, and after a notice's publish and before its key, and runs the forge follower's passes across a
   restart: each record and each notice once.
9. **Pre-PR task tracking, late links, closed PRs, and post-`Complete` landing:** Removed task with 0 PRs (`request_exclusion: true`) attaches PR #1 linked before `Complete` (`Pending { trigger: LateLinkedPr }`) and ignores PR #2 linked at `link_seq >= completed_seq`; PR #3 closing without landing transitions to `ClosedWithoutLanding` and leaves active watch; PR #1 landing after `Complete` records `RemovalLateMergeObserved` and `post_completion_warnings` without reopening `Complete` or mutating `B`'s finished candidate record (`candidate.invalidated` remains `None`), notifies board lead once, and allows `ResolveLateMerge` by `manages_board(by, B)`; a landing first seen without a merge commit (`TaskChange::Linked { merged }` with `merge: None`) and then with one through fresh forge state records one `RemovalLateMergeObserved`, one `RemovalLandingCommitLearned`, one warning, and one lead notice.

### 6.5 Reconciled Anthub Bus-Contract Analysis (`hub-m77`, `ants-ww8`, & `ants-du1` PR #193 `ae459d1c`)

`ants-nu3` v1 and **`v0.17.0`** (`ants-ww8`) ship with **zero required Anthub or `ants-proto::forge` changes** for
disarm or removal reconciliation — every missing optional field degrades cleanly to `Unknown`, and all forge actions
stay external.

**Verified against `origin/main` `8095ec97` (`crates/ants-proto/src/forge.rs:436-568`, `docs/design/forge-waits.md:138-159`):**
- **`ForgePull.merge_readiness` ALREADY SHIPPED (`ants-du1` / PR #193 `ae459d1c`):** The prior `§6.3` claim that `ForgePull` lacks auto-merge/queue state is obsolete. Anthub's native publisher already publishes typed `merge_readiness` (`eligibility`, `arm: queued|armed|unarmed|unknown`, `unarmed_reason: cancelled|human_author|auto_arm_off|predates_auto_arm|disarmed|unknown`, `episode`), and `ants-proto::forge` exposes `ForgePull::readiness()` with whole-object decode isolation (`decode_readiness`) and independent field-local `Unknown`.
- **Consume current KV state, never infer from `ANTS_FORGE` event history:** `ants-nu3.8.1` reads `ForgePull::readiness()` directly from fresh active `FORGE_STATE_BUCKET` (`now - meta.put_at` in `[0, 5m)`, `covered` / `boards_covered` validated). Do **NOT** add `ForgePull.auto_merge` or `ForgeChange::Disarmed` to `ants-proto::forge`.

**Remaining optional post-v1 extensions (strictly OUT of `ants-nu3` v1 prerequisites):**

| Optional post-v1 extension | Current conservative v1 behavior in `ants-nu3` | Prerequisite for v1? |
|---|---|---|
| Additive `#[serde(default, skip_serializing_if = "Option::is_none")] pub base_branch: Option<String>` on `ForgePull` (and optionally `ForgeChange::Landed` / `MergedPull`) | `LandedEvidence.branch` is `None` (renders `unknown`); `LandedEvidence.repo` comes from `ForgePull.repo` / canonical URL; containment still binds to explicit `BoardTarget` + authorized `ContainmentAttestation`. | **No** (optional additive upgrade) |
| External forge conditional-cancel API (`expected_head` + `arm_revision`/ETag returning typed `cancelled \| already_landed \| changed`) | External operators run `anthub -R ACCOUNT/REPO pr merge N --cancel`, re-read PR/queue, and record `ResolveDisarm`; keeper detects re-arm/head-change/late-landing via `FORGE_STATE_BUCKET` and `Task.links`. | **No** (external to Ants; strictly post-v1) |

---

## 7. Shared Typed Contract (`ants-proto` & `ants-client`)

### 7.1 `ants-proto` Wire Types (Zero I/O, `wasm32`-clean)

1. **Mutations (`TaskOp` extensions over existing `TaskRequest` / `ants.taskadm.*`):**
   - `TaskOp::Milestone(MilestoneOp)`: `Create`, `Invite`, `Respond`, `Leave`, `SetBoardTarget`, `RecordBranchTip`,
     `ScopeAdd`, `SetBlocker`, `AttestContainment`, `RemoveTasks`, `ResolveDisarm`, `ResolveLateMerge`, `Activate`,
     `Freeze`, `GrantException`, `RevokeException`, `RecordCandidate`, `VerifyCandidate`, `SignOffCandidate`,
     `CarryOver`, `Complete`.
   - `MilestoneEvent` additions for removal/target/disarm audit: `BoardTargetSet`, `BranchTipRecorded`,
     `ContainmentAttested`, `RemovalPrWatchAdded`, `RemovalDisarmResolved`, `RemovalDisarmReopened`,
     `RemovalPrClosed`, `RemovalPrObserved { removal_seq, pr_url, head, arm, at }`,
     `RemovalLateMergeObserved { removal_seq, task, pr_url, repo, branch, head, merge_sha, at, post_completion }`,
     `RemovalLandingCommitLearned { removal_seq, pr_url, merge_sha, at }`, `LateMergeResolved`.
   - `TaskOp::BoardFocus(FocusOp)`: `SetFocus { board, milestone, reason }`, `SetPolicy { board, spillover, backlog }`.
   - `TaskChange::Closed`: add `duplicate_of: Option<TaskId>`, `removal_preview_digest: Option<String>`,
     `request_exclusion: bool`, `approval: Option<ScopeApproval>`, `candidate_decision: Option<CandidateDecision>`,
     `removal_action: Option<RemovalAction>`.
   - `ScopeApproval` and `CandidateDecision`, carried by every removal entry point (`RemoveTasks`, `Leave` with
     scoped tasks, `Closed` Case 3) and kept on `RemovalRecord` (`docs/spec/tasks.md` "After freeze", "The record"):
     ```rust
     /// The explicit after-freeze approval of a scope reduction on a board, by one who acts for it.
     #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
     pub struct ScopeApproval {
         pub by: UserId,
         pub at: DateTime<Utc>,
     }

     /// The decision recorded for a scope reduction on a board with a pinned candidate. It names that
     /// candidate, which the removal voids (`candidate.invalidated`) until one is recorded and verified again.
     #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
     pub struct CandidateDecision {
         pub version: String,
         pub commit: String,
         pub by: UserId,
         pub at: DateTime<Utc>,
         pub reason: String, // non-empty, <= MAX_TASK_REASON
     }
     ```
     The keeper requires `candidate_decision` exactly when the bound preview has `candidate_decision_required` for
     the removed task's board (a candidate recorded and not invalidated, `RemovalPreview.candidate_decision_required_boards`).
     Missing, or naming another `version`/`commit` than the pinned candidate, refuses with
     `DecisionRequired { board, milestone }`; given where none is required, refuses with `Invalid`. `by` must act for
     the board, as for `approval`. A removal with a pinned candidate thus records both `approval` and
     `candidate_decision`, and its `evidence_at_apply.board_target` is that candidate (Fixture 7).
   - `TaskChange::DuplicateDepReplaced { from: TaskId, to: TaskId }` (keeper-only internal reconcile change).
   - `TaskChange::AttemptStarted` and `TaskChange::Stalled`: each adds `#[serde(default, skip_serializing_if = "Option::is_none")] pub focus_seq: Option<u64>` (`Stalled.focus_seq` is set by `leads/follow.rs` on non-live `Ready`/`Pool` stalls and `None` on parked wait-deadline stalls).
   - `Task`: adds `#[serde(default)] pub graph_seq: u64` (settled ONLY on `Created`, `Closed`, `Reopened`, `DependencyAdded`, `DependencyRemoved`, `DuplicateDepReplaced`, or `Edited { kind }`) for deterministic `board_policy_seq(B)`, and `#[serde(default, skip_serializing_if = "Vec::is_empty")] pub pending_removal_watches: Vec<PendingRemovalWatch>` (durable crash-safe pre-`Complete` link queue cleared by `reconcile_pending`).
   - **Extended `TaskOutcome` and `View::Stored`** (so allotted milestone IDs, focus updates, created follow-up tasks,
     and outstanding disarms round-trip and replay identically on retry!):
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
     #[serde(tag = "outcome", rename_all = "snake_case")]
     pub enum TaskOutcome {
         Applied { task: TaskId, last: u64 },
         MilestoneApplied {
             milestone: MilestoneId,
             last: u64,
             #[serde(default, skip_serializing_if = "Vec::is_empty")]
             created_tasks: Vec<TaskId>,
             #[serde(default, skip_serializing_if = "Vec::is_empty")]
             skipped_follow_ups: Vec<SkippedFollowUp>,
             #[serde(default, skip_serializing_if = "Vec::is_empty")]
             outstanding_disarms: Vec<OutstandingDisarm>,
         },
         FocusApplied { board: BoardPrefix, last: u64 },
         Changed { task: TaskId },
         MilestoneChanged { milestone: MilestoneId },
         FocusChanged { board: BoardPrefix },
         Refused { refusal: TaskRefusal },
     }
     ```
   - `TaskRefusal` additions: `NoSuchMilestone`, `BoardNotParticipating`, `MilestoneWrongPhase`,
     `MilestoneHeld { task, board, hold }`, `QueueStale { task }`, `RemovalPreviewRequired { milestone }`,
     `RemovalPreviewInvalidated { milestone, reasons: Vec<PreviewInvalidationReason> }`,
     `DisarmHeadMismatch { expected: String, got: String }`,
     `DisarmContradictsForge { arm: ObservableArmState }`,
     `PullAlreadyClosed { pr_url: String }`, `PullAlreadyLanded { pr_url: String }`,
     `ApprovalRequired { board, milestone }`, `DecisionRequired { board, milestone }`,
     `BoardNotReady { board, reasons }`, `NotYetEnabled { what }`; extend `Cycle { path: Vec<CycleNode> }` (redacted
     for unreadable boards).
   - `PreviewInvalidationReason`:
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
     #[serde(tag = "reason", rename_all = "snake_case")]
     pub enum PreviewInvalidationReason {
         MilestoneChanged,
         ExclusionModeChanged,
         BoardTargetChanged { board: BoardPrefix },
         CandidateChanged { board: BoardPrefix },
         TaskChanged { task: TaskId },
         DependenciesChanged { task: TaskId },
         PullRequestChanged { task: TaskId, pr_url: String },
         ContainmentEvidenceChanged { task: TaskId, pr_url: String },
         CandidateVerificationChanged { task: TaskId },
         /// Emitted whenever any changed board/task/PR/evidence is on a board with `!scope.can_read(board)`.
         RestrictedBoardChanged { board: BoardPrefix },
     }
     ```
   - `LateMergeWarning` (projected in `MilestoneSnapshot` for both pre-`Complete` and post-`Complete` late landings; projected for Web per `§7.1` G4 and Fixture 7):
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
     pub struct LateMergeWarning {
         pub board: BoardPrefix,
         pub removal_seq: u64,
         pub task: TaskId,
         pub pr_url: String,
         pub repo: String,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pub branch: Option<String>,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pub head: Option<String>,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pub merge_sha: Option<String>,
         pub observed_at: DateTime<Utc>,
         pub post_completion: bool, // true => warns on MilestoneSnapshot without reopening phase: Complete
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pub resolution: Option<LateMergeResolution>,
         pub allowed_actions: Vec<LateMergeAction>,
     }
     ```
2. **Shared Pull-Link Resolution Types (`crates/ants-proto/src/tasks/pulls.rs`, Zero Crate Cycle — G1):**
   - Move `PullLink`, `Tie`, `LinkedThread`, `Unlinked`, `PullThreads`, and pure `pulls::resolve(link, task)` from
     `crates/ants-client/src/pulls.rs` into **`crates/ants-proto/src/tasks/pulls.rs`** (matching `ants-proto`'s
     `tasks.rs` + `tasks/` convention, zero I/O, `wasm32`-clean). `mod tasks` is private (`ants-proto/src/lib.rs:53`), so
     the one public path is the `ants_proto` root: `ants_proto::{PullLink, Tie, LinkedThread, Unlinked, PullThreads,
     resolve_pull_threads, resolve_pull_threads_scoped}` (no `ants_proto::pulls` or `ants_proto::tasks::pulls`). Keep
     `crates/ants-client/src/pulls.rs` as a thin re-export
     (`pub use ants_proto::{LinkedThread, PullLink, PullThreads, Tie, Unlinked, resolve_pull_threads as resolve, resolve_pull_threads_scoped as resolve_scoped};`,
     preserving `ants-client/src/lib.rs:22`). Neither `ants-proto` nor `ants-daemon` depends on `ants-client`.
   - Extend `Unlinked` with `Restricted`:
     ```rust
     #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
     #[serde(rename_all = "snake_case")]
     pub enum Unlinked {
         NoLink,
         NoSuchTask,
         NotTaskThread,
         TaskHasNoThread,
         /// The named task's board is unreadable under the viewer's `ReadScope`.
         /// Returned for ANY task ID on a restricted board regardless of existence,
         /// and NEVER falls back to `link.thread`.
         Restricted,
     }
     ```
   - Keeper resolution `ants_proto::resolve_pull_threads_scoped(link: &PullLink, scope: &ReadScope, set: &TaskSet) -> PullThreads`:
     1. `link.task == None` → `pulls::resolve(link, None)` (`Tie::Branch` when `link.thread.is_some()`, else
        `Unlinked::NoLink`).
     2. `link.task == Some(id)` and `!scope.can_read(&id.board())` → `PullThreads { threads: vec![], unlinked: Some(Unlinked::Restricted) }`
        checked **before** `set.get(id)` so existence is never leaked and `link.thread` is never used as a fallback.
     3. `link.task == Some(id)` and `scope.can_read(&id.board())` → `pulls::resolve(link, set.get(id))`, preserving
        exact `Tie::Task`, ordered task threads (oldest first), `assignee`, `channel`, and `Unlinked::{NoSuchTask,
        NotTaskThread, TaskHasNoThread}` with zero fallback to branch.

3. **Authorized Reads (`TaskReadRequest` / `TaskReadReply` / `TaskReadOutcome` over `ants.taskread.*` — G1–G6):**
   ```rust
   pub const MAX_PULL_THREAD_LINKS: usize = 64;
   pub const DEFAULT_MILESTONE_TASK_LIMIT: u32 = 200;
   pub const MAX_MILESTONE_TASK_LIMIT: u32 = 500;
   pub const DEFAULT_MILESTONE_LIST_LIMIT: u32 = 100;
   pub const MAX_MILESTONE_LIST_LIMIT: u32 = 200;

   #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
   #[serde(rename_all = "snake_case")]
   pub enum TaskReadRoute {
       Ant,
       Person,
       Web,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   pub struct TaskReadRequest {
       pub id: Uuid,
       pub by: UserId,
       pub route: TaskReadRoute,
       pub op: TaskReadOp,
       pub requested_at: DateTime<Utc>,
       pub expires_at: DateTime<Utc>,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   pub struct TaskReadReply {
       pub request_id: Uuid,
       pub by: UserId,
       pub route: TaskReadRoute,
       #[serde(flatten)]
       pub outcome: TaskReadOutcome,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   #[serde(tag = "outcome", rename_all = "snake_case")]
   pub enum TaskReadOutcome {
       Milestones(MilestoneListSnapshot),
       Milestone(MilestoneSnapshot),
       RemovalPreview(RemovalPreview),
       TaskWhy(TaskWhySnapshot),
       PullThreads(PullThreadsSnapshot),
       /// Definitive keeper-level denial (never a transient transport error).
       Denied(TaskReadDenial),
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   #[serde(tag = "denial", rename_all = "snake_case")]
   pub enum TaskReadDenial {
       /// Returned for any task/resource on an unreadable board regardless of existence.
       Restricted { board: BoardPrefix },
       /// Named milestone, task (on a readable board), or board filter not found.
       NotFound { what: String },
       /// Fail-closed cutover gate: `WebRestricted` board present while `web_read_cutover < 5`.
       CutoverIncomplete { message: String },
       /// Malformed request (e.g. batch > `MAX_PULL_THREAD_LINKS`, invalid cursor, `limit == 0`).
       Invalid { why: String },
   }
   ```
   - **Operations (`TaskReadOp`):**
     - `TaskReadOp::ListMilestones(ListMilestonesQuery { board: Option<BoardPrefix>, phase: Option<MilestonePhase>, include_completed: bool, cursor: Option<MilestoneId>, limit: Option<u32> })` → `MilestoneListSnapshot`
       - **List filter & aggregate semantics (G5):** `board: Some(B)` selects milestones where `B` is in `Accepted` or
         `Invited` participation (regardless of whether `B` is readable or `WebRestricted`; `Declined`/`Left` excluded).
         `phase: None` with `include_completed: false` (default) excludes `Complete`; `phase: Some(Complete)` or
         `include_completed: true` includes `Complete`. Every `MilestoneListItem.overall` ALWAYS aggregates across ALL
         `Accepted` boards of that milestone, and `board_focuses` reports the current `active_focus`, `spillover`, and
         `backlog` per board in the filter scope (or all boards when `board: None`).
       - **List board summary target (G5):** each `MilestoneListItem.boards[]` entry carries the board's active
         target as `target: EvidenceTarget` (`candidate`, `branch` or `unset`, by `§6.1` precedence), the same value
         as that board's `MilestoneBoardSnapshot.target` in `ShowMilestone`; there is no separate `target_branch`
         field. At the same `log_seq`, a board's list entry and its detail entry carry equal `target`, `candidate`,
         `ready`, `not_ready_reasons` and `counts`, and the list's `overall` equals the detail's.
     - `TaskReadOp::ShowMilestone(ShowMilestoneQuery { milestone: MilestoneId, board: Option<BoardPrefix>, task_scope: MilestoneTaskScope, cursor: Option<String>, limit: Option<u32> })` → `MilestoneSnapshot`
       - **Detail filter & aggregate semantics (G3, G5):** `task_scope` defaults to `MilestoneTaskScope::Open` (all
         non-closed tasks: `open | active | waiting | stalled | deferred`), or `MilestoneTaskScope::All` (all scoped
         tasks including `done | failed`). Ordering per readable board is deterministic: blockers first, then
         non-closed before closed, then `(priority, created_at, id)`. Each `MilestoneBoardSnapshot` includes
         `tasks_scope`, `tasks_total`, `tasks_truncated`, and `next_cursor` (opaque `<board>:<task_id>` keyset cursor;
         default `limit = 200`, max `500`), so typical milestones return the **complete** matching task set in one RPC
         and large milestones page deterministically. Every `MilestoneTaskView` includes `assignee`, `dispatch_rank`
         (snake_case `Option<DispatchRank>`, `Some` **only** for dependency-ready non-live `Open` eligible tasks per
         `§4.1`), `focus_hold`, `unlanded_result_pr: Option<String>`, `pending_reviews: Vec<PendingReviewRef>`,
         `waiting_on_prereqs: Vec<BlockerRef>`, and `dependencies: Vec<TaskDepView>` (direct `Blocks`/`ParentChild`
         edges, redacted via `BlockerRef::Restricted` for unreadable boards).
       - **Aggregate scope when `board: Some(B)`:** If `B` does not participate in `milestone`, the keeper returns
         `TaskReadOutcome::Denied(TaskReadDenial::NotFound { .. })`. If `B` participates, `boards` contains ONLY `[B]`
         (full task rows if `readable`, or `tasks: []` + `redacted_counts` if `!readable`), while `overall` **ALWAYS**
         reports the whole-milestone aggregate across ALL `Accepted` boards (never substituting `B`'s local counts for
         the milestone total) and echoes `filter: { board: Some(B), task_scope }`.
       - **Persisted removal history, exposure, and post-completion projection (G4, over `§6.1`–`§6.4` of
         `ants-nu3.3.3`):** A prospective `RemovalPreview` cannot supply history, so `MilestoneSnapshot` detail
         projects what `_m.id.<M>` persisted at and after each apply, never re-evaluating it:
         - **`MilestoneBoardSnapshot.removal_records: Vec<RemovalRecord>`** (readable boards): one immutable record per
           applied removal of a task homed on the board (`RemoveTasks`, `Leave`, or duplicate-close Case 3), appended at
           `T1` with the evidence the keeper evaluated for the bound `preview_digest` at apply, frozen:
           ```rust
           #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
           #[serde(tag = "kind", rename_all = "snake_case")]
           pub enum RemovalKind {
               RemoveTasks,
               Leave,
               DuplicateClose { duplicate_of: TaskId },
           }

           #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
           pub struct RemovalRecord {
               pub removal_seq: u64,
               pub task: TaskId,
               pub board: BoardPrefix,
               pub kind: RemovalKind,
               pub by: UserId,
               pub at: DateTime<Utc>,
               pub reason: String,
               pub request_exclusion: bool,
               pub preview_digest: String,
               pub was_blocker: bool,
               pub work_state_at_apply: RemovalWorkState,
               /// Exactly the `evidence` of the bound preview item at apply (`board_target`, per-PR
               /// `landed` / `contained` / `observable_arm`, `verified_in_candidate`), each slot `Known` or
               /// `Unknown { reason }`. Later forge or attestation changes never rewrite it; they appear in the
               /// matching `RemovalExposure` instead.
               pub evidence_at_apply: TaskRemovalEvidence,
               /// The approval recorded with the removal, `{ by, at }` (`ScopeApproval`, as on `TaskChange::Closed`).
               #[serde(default, skip_serializing_if = "Option::is_none")]
               pub approval: Option<ScopeApproval>,
               #[serde(default, skip_serializing_if = "Option::is_none")]
               pub candidate_decision: Option<CandidateDecision>,
               #[serde(default, skip_serializing_if = "Vec::is_empty")]
               pub created_tasks: Vec<TaskId>,
           }
           ```
           Three fields of removal history name tasks that may be on other boards: a Case 3 `duplicate_of` (the
           original stays on another milestone's board or a non-participating board); `RemovalRecord.created_tasks`;
           and `LateMergeResolution.created_tasks`, reached through `RemovalExposure.late_merge_decision` and
           `LateMergeWarning.resolution`. Both `created_tasks` hold the follow-ups of `CreateRevertTasks` /
           `CreateFeatureDisableTask`, which may be created on any board: the spec's removal table offers revert and
           disable tasks with no board limit (`docs/spec/tasks.md:270`). In v1 every reader reads every board (`§5.2`), so all
           three serialize as stored `TaskId`s. Projecting them by the referenced task's own board is left to the
           visibility design that follows `§5.4`'s Option B (Web G4, `ants-rp8`).
           `TaskRemovalEvidence` (`§6.1`) is the preview item's `evidence` type (Fixture 2) and `RemovalWorkState` names its
           `work_state` type, so CLI, `ants chat`, MCP and Web
           render history and preview with one helper. `affected_dependents` is not persisted: dependents on any
           board are a live read (`dependencies` on task rows).
         - **`MilestoneBoardSnapshot.removal_exposures: Vec<RemovalExposure>`** (readable boards): the live
           `§6.4` exposure per removed task, joined to its record by `(removal_seq, task)` — `watched_prs` (empty for
           a task removed before any PR, still shown as tracked), per-PR `watch_state`, `last_head`, `last_arm`
           (`ObservableArmState`, `unknown` when no fresh bus state), `disarm` (`pending { trigger }` or
           `resolved { observed_disarmed | accepted_risk }`, never merged into one "done" state) with
           `disarm_history`, `late_merges`, and `late_merge_decision`.
         - **`MilestoneSnapshot.milestone.post_completion_exposure: bool` and
           `MilestoneSnapshot.post_completion_warnings: Vec<LateMergeWarning>`** (the flag in the `milestone`
           summary, the warnings at the root, as in Fixtures 1 and 7): warnings of readable boards only;
           `post_completion_exposure` stays the milestone-wide flag (like the aggregate counts, it names no board,
           task or PR).
         - **Restricted boards** (`!scope.can_read(B)`): `removal_records: []`, `removal_exposures: []`, B's
           post-completion warnings omitted from `post_completion_warnings`, and only the counts
           `redacted_removals`, `redacted_watched_prs`, `redacted_pending_disarms`, `redacted_late_merge_warnings`
           (pending + post-completion, unresolved) — zero task ID, PR URL, repo, branch, SHA, actor, time, reason,
           or unknown reason.
         - **Unknown variants on readable boards:** `EvidenceSlot::Unknown { reason: Some(_) }` and
           `ObservableArmState::Unknown` render as unknown, never as absent, landed, contained or disarmed.
         - **Paging and reprojection:** removal history and exposures are returned whole on every page of
           `ShowMilestone`, independent of `task_scope`, `cursor` and `limit` (removed tasks are not task rows); they
           are folded from `_m.id.<M>` only, so reads at the same `(log_seq, boards_seq)` under the same rights are
           identical before and after a keeper restart, and a board turning `WebRestricted` empties them on the next
           reprojection (Web replaces its cached history, `§5.2`). Fixture 7 (`§8.7`) is the canonical shape.
     - `TaskReadOp::RemovalPreview { milestone, tasks, request_exclusion }` → `RemovalPreview`
     - `TaskReadOp::TaskWhy { task }` → `TaskWhySnapshot { schema_version, log_seq, boards_seq, as_of, task, board, ready_reasons: Vec<ProjectedNotReady>, focus_hold: Option<FocusHold>, dispatch_rank: Option<DispatchRank>, waiting_on_prereqs: Vec<BlockerRef> }`
       (or `TaskReadOutcome::Denied(TaskReadDenial::Restricted { board })` for any task ID on an unreadable board,
       without confirming existence)
     - `TaskReadOp::PullThreads { links: Vec<PullLink> }` → `PullThreadsSnapshot { schema_version, log_seq, boards_seq, as_of, results: Vec<PullThreads> }`
       (positional 1:1 with `links`: `results.len() == links.len()`)
   - Every read response carries `schema_version: u32` (`1`), `log_seq: u64` (`TASKS_BUCKET` `view.upto`),
     `boards_seq: u64` (`BOARDS_BUCKET` latest sequence), and `as_of: DateTime<Utc>` (NATS server clock).

### 7.2 `ants-client` Shared API (`crates/ants-client/src/client/milestones.rs`, `threads.rs`, `device.rs`)

All methods compile cleanly on `wasm32-unknown-unknown`, enforce `Capabilities::taskread` locally (returning
`Err(ErrorKind::CapabilityMissing { capability: "taskread" })` when absent — zero version gate, zero raw fallback),
route deterministically from `Session.web` (`ants.taskread.<human>.web` → `_INBOX.<human>.taskread.web` for web;
`ants.taskread.<human>.person` → `_PERSON.<human>.taskread` for CLI/`ants chat`), and correlate concurrent same-user
calls by echoed `request_id: Uuid` under subscribe-before-publish (`TASKREAD_WAIT = 10s` overall deadline):

```rust
/// Exhaustive wasm32-serializable outcome for keeper-projected read-only calls.
/// Transient transport/protocol errors and missing local capabilities stay `Err(crate::error::Error)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ReadOutcome<T> {
    Ok(T),
    /// Definitive keeper denial: web views MUST clear previously cached rows/messages for this resource
    /// even when `log_seq` has not changed.
    Denied(TaskReadDenial),
}
```

- `Client::milestones(&self, query: &ListMilestonesQuery) -> Result<ReadOutcome<MilestoneListSnapshot>, Error>`
- `Client::milestone(&self, query: &ShowMilestoneQuery) -> Result<ReadOutcome<MilestoneSnapshot>, Error>`
- `Client::removal_preview(&self, id: &MilestoneId, tasks: &[TaskId], request_exclusion: bool) -> Result<ReadOutcome<RemovalPreview>, Error>`
- `Client::task_why(&self, task: &TaskId) -> Result<ReadOutcome<TaskWhySnapshot>, Error>`
- `Client::pull_threads(&self, link: &PullLink) -> Result<ReadOutcome<PullThreads>, Error>`
  - Keeps the `&PullLink` argument and `pulls::resolve` semantics (`crates/ants-client/src/client/threads.rs:60`); the return
    type changes from `Result<PullThreads, Error>` to `Result<ReadOutcome<PullThreads>, Error>`, so ants-web's callers
    match the `Denied` arm.
  - When `link.task.is_none()`: resolves **locally** via `ants_proto::resolve_pull_threads(link, None)` with **zero** keeper
    RPC and without requiring `Capabilities::taskread` (`Tie::Branch` or `Unlinked::NoLink`).
  - When `link.task.is_some()`: checks `Capabilities::taskread`, sends `TaskReadOp::PullThreads { links: vec![link.clone()] }`,
    and returns `ReadOutcome::Ok(PullThreads)` (including `Unlinked::Restricted` on unreadable boards) or
    `ReadOutcome::Denied(denial)` (e.g. `CutoverIncomplete`).
- `Client::pull_threads_batch(&self, links: &[PullLink]) -> Result<ReadOutcome<PullThreadsSnapshot>, Error>`
  - Batch variant preserving exact positional order; resolves locally if every link has `task: None`, otherwise sends
    `TaskReadOp::PullThreads { links: links.to_vec() }`.
- Re-exports `pub use ants_proto::{LinkedThread, PullLink, PullThreads, Tie, Unlinked, resolve_pull_threads as resolve, resolve_pull_threads_scoped as resolve_scoped};` in
  `crates/ants-client/src/pulls.rs`.
- Pure shared derivation & formatting helpers in `crates/ants-client/src/milestones.rs` (ensuring identical rendering
  across CLI, `ants chat`, and `ants-web`, with untrusted text scrubbed via `ants_proto::text` on terminal surfaces):
  `original_commitment_progress(counts)`, `board_readiness_summary(board)`, `aggregate_readiness_summary(snapshot)`,
  `format_evidence_target(target)`, `summarize_removal_evidence(evidence)` (rendering `Landed`, `Contained`, and
  `VerifiedInCandidate` strictly apart with the non-exclusion notice, for both `RemovalPreview` items and
  `RemovalRecord.evidence_at_apply`), `summarize_disarm(disarm)` (rendering `observable_arm` apart from `Pending` /
  `ObservedDisarmed` / `AcceptedRisk`), and `exposure_summary(snapshot)` (counting readable exposures and the
  `redacted_*` counts of restricted boards).

---

## 8. Exact Fixture Shapes & Consumer Reference (`ants-nu3.4`, `.6`, `.8.1`, `.10`, `hub-m77`, `web-l2j`)

Canonical versioned fixtures live in `crates/ants-proto/tests/fixtures/milestones/` (reused by `.4`, `.6`, `.8.1`,
`.10`, `.11`, `.14`, and `web-3g7`).

> **v1 has no board visibility (§5.2, `ants-7mc`).** The fixtures below were written with board `hub` restricted from
> web viewer `alice`. v1's fixtures show `hub` as a readable board: its rows, targets, evidence, removal history and
> PR threads in full, no `kind: "restricted"` values, `redacted_*` counts, `restricted_boards` or `boards_seq`, and
> Fixture 6's denial as `not_found`. The restricted shapes stay here as the reference for when visibility comes.

### 8.1 Fixture 1: Three-Board Shared `MilestoneSnapshot` (`ants`, `hub`, `web` + Restricted Redaction, `task_scope: "open"`)

One shared milestone `"Sign-up on the host"` (`ms-k4p`) in `release_candidate` (entered when `ants` recorded `0.9.0-rc.1`;
`hub` has not yet recorded its candidate; `web` is unversioned and `pending` on `ms-msg`). Projected for a restricted
web viewer (`alice`, `web: true`) where board `hub` has `BoardVisibility::WebRestricted`, queried with
`ShowMilestoneQuery { milestone: "ms-k4p", board: None, task_scope: Open, cursor: None, limit: None }`. Every open task
of every readable board appears (`ants`: all 3 open tasks; `web`: 1 open task; `hub`: redacted, `tasks: []`); `hub`'s
`target` is `{ "kind": "restricted" }` with zero repo/branch/commit leakage, and removal history and exposure on `hub`
degrade to redacted counts only:

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "boards_seq": 18,
  "as_of": "2026-12-15T18:00:00Z",
  "viewer": { "by": "alice", "web": true, "restricted_boards": ["hub"] },
  "filter": { "board": null, "task_scope": "open" },
  "milestone": {
    "id": "ms-k4p",
    "name": "Sign-up on the host",
    "owner_board": "ants",
    "phase": "release_candidate",
    "release_path": true,
    "frozen_at": "2026-12-14T16:00:00Z",
    "post_completion_exposure": false
  },
  "overall": {
    "ready": false,
    "not_ready_boards": ["ants", "hub"],
    "pending_disarms": 0,
    "late_merge_warnings": 0,
    "counts": {
      "original_committed": 20,
      "added_after_activation": 2,
      "completed_from_original": 12,
      "completed_total": 13,
      "failed_not_delivered": 1,
      "removed_from_original": 1,
      "removed_added": 0,
      "carried_over_from_original": 1,
      "carried_over_added": 0,
      "remaining_open": 6,
      "blockers_total": 6,
      "blockers_done": 4,
      "blockers_failed": 0,
      "blockers_unlanded_or_review": 2,
      "pending_reviews": 2
    }
  },
  "post_completion_warnings": [],
  "boards": [
    {
      "board": "ants",
      "readable": true,
      "participation": "accepted",
      "local_owner": "ganondorf",
      "release_version": "0.9.0",
      "target": {
        "kind": "candidate",
        "version": "0.9.0-rc.1",
        "commit": "8318695e49b19c6230e6db515f89415061cab135"
      },
      "focus": { "status": "focused", "spillover": false, "backlog": false },
      "candidate": {
        "version": "0.9.0-rc.1",
        "commit": "8318695e49b19c6230e6db515f89415061cab135",
        "verified": true,
        "signed_off": false,
        "invalidated": null
      },
      "ready": false,
      "not_ready_reasons": [
        { "code": "blocker_open", "count": 1 },
        { "code": "candidate_not_signed_off", "version": "0.9.0-rc.1" }
      ],
      "counts": {
        "original_committed": 9, "added_after_activation": 1,
        "completed_from_original": 7, "completed_total": 7,
        "failed_not_delivered": 0, "removed_from_original": 0, "removed_added": 0,
        "carried_over_from_original": 0, "carried_over_added": 0, "remaining_open": 3,
        "blockers_total": 3, "blockers_done": 2, "blockers_failed": 0,
        "blockers_unlanded_or_review": 1, "pending_reviews": 1
      },
      "tasks_scope": "open",
      "tasks_total": 3,
      "tasks_truncated": false,
      "next_cursor": null,
      "tasks": [
        {
          "id": "ants-a1",
          "title": "Publish accounts directory records in ants-proto",
          "state": "waiting",
          "kind": "task",
          "priority": 1,
          "assignee": { "kind": "ant", "ant": "ganondorf-wire" },
          "is_blocker": true,
          "in_original_commitment": true,
          "freeze_exception": null,
          "dispatch_rank": null,
          "focus_hold": null,
          "unlanded_result_pr": "https://anthub.quangle.net/quang/ants#201",
          "pending_reviews": [
            {
              "id": "ants-a1.1",
              "title": "Review accounts directory records",
              "state": "open",
              "assignee": { "kind": "ant", "ant": "rauru" }
            }
          ],
          "waiting_on_prereqs": [],
          "dependencies": []
        },
        {
          "id": "ants-a2",
          "title": "Fix hosted login pairing redirect on empty state",
          "state": "open",
          "kind": "bug",
          "priority": 1,
          "assignee": { "kind": "ant", "ant": "ganondorf-cli" },
          "is_blocker": false,
          "in_original_commitment": false,
          "freeze_exception": null,
          "dispatch_rank": "focused_scope",
          "focus_hold": null,
          "unlanded_result_pr": null,
          "pending_reviews": [],
          "waiting_on_prereqs": [],
          "dependencies": []
        },
        {
          "id": "ants-a5",
          "title": "Polish colony export diagnostic wording",
          "state": "open",
          "kind": "task",
          "priority": 2,
          "assignee": null,
          "is_blocker": false,
          "in_original_commitment": true,
          "freeze_exception": null,
          "dispatch_rank": null,
          "focus_hold": {
            "hold": "frozen",
            "milestone": "ms-k4p",
            "milestone_name": "Sign-up on the host",
            "phase": "release_candidate"
          },
          "unlanded_result_pr": null,
          "pending_reviews": [],
          "waiting_on_prereqs": [],
          "dependencies": []
        }
      ],
      "removal_records": [],
      "removal_exposures": [],
      "redacted_counts": {},
      "redacted_removals": 0,
      "redacted_watched_prs": 0,
      "redacted_pending_disarms": 0,
      "redacted_late_merge_warnings": 0
    },
    {
      "board": "hub",
      "readable": false,
      "participation": "accepted",
      "local_owner": "daruk",
      "release_version": "1.4.0",
      "target": { "kind": "restricted" },
      "focus": { "status": "focused", "spillover": false, "backlog": false },
      "candidate": null,
      "ready": false,
      "not_ready_reasons": [
        { "code": "blocker_open", "count": 1 },
        { "code": "candidate_missing" }
      ],
      "counts": {
        "original_committed": 6, "added_after_activation": 0,
        "completed_from_original": 4, "completed_total": 4,
        "failed_not_delivered": 0, "removed_from_original": 0, "removed_added": 0,
        "carried_over_from_original": 0, "carried_over_added": 0, "remaining_open": 2,
        "blockers_total": 2, "blockers_done": 1, "blockers_failed": 0,
        "blockers_unlanded_or_review": 1, "pending_reviews": 1
      },
      "tasks_scope": "open",
      "tasks_total": 0,
      "tasks_truncated": false,
      "next_cursor": null,
      "tasks": [],
      "removal_records": [],
      "removal_exposures": [],
      "redacted_counts": { "done": 4, "open": 1, "waiting": 1 },
      "redacted_removals": 0,
      "redacted_watched_prs": 0,
      "redacted_pending_disarms": 0,
      "redacted_late_merge_warnings": 0
    },
    {
      "board": "web",
      "readable": true,
      "participation": "accepted",
      "local_owner": "mipha",
      "release_version": null,
      "target": {
        "kind": "branch",
        "repo": "https://anthub.quangle.net/quang/ants-web",
        "branch": "main",
        "tip_sha": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
        "tip_as_of": "2026-12-15T17:55:00Z"
      },
      "focus": { "status": "pending", "active_focus": "ms-msg", "spillover": false, "backlog": false },
      "candidate": null,
      "ready": true,
      "not_ready_reasons": [],
      "counts": {
        "original_committed": 5, "added_after_activation": 1,
        "completed_from_original": 1, "completed_total": 2,
        "failed_not_delivered": 1, "removed_from_original": 1, "removed_added": 0,
        "carried_over_from_original": 1, "carried_over_added": 0, "remaining_open": 1,
        "blockers_total": 1, "blockers_done": 1, "blockers_failed": 0,
        "blockers_unlanded_or_review": 0, "pending_reviews": 0
      },
      "tasks_scope": "open",
      "tasks_total": 1,
      "tasks_truncated": false,
      "next_cursor": null,
      "tasks": [
        {
          "id": "web-w4",
          "title": "Show sign-up pairing state",
          "state": "open",
          "kind": "task",
          "priority": 2,
          "assignee": { "kind": "ant", "ant": "mipha-host" },
          "is_blocker": false,
          "in_original_commitment": true,
          "freeze_exception": null,
          "dispatch_rank": null,
          "focus_hold": {
            "hold": "frozen",
            "milestone": "ms-k4p",
            "milestone_name": "Sign-up on the host",
            "phase": "release_candidate"
          },
          "unlanded_result_pr": null,
          "pending_reviews": [],
          "waiting_on_prereqs": [{ "kind": "restricted", "board": "hub", "state": "open" }],
          "dependencies": [
            { "kind": "blocks", "target": { "kind": "restricted", "board": "hub", "state": "open" } }
          ]
        }
      ],
      "removal_records": [
        {
          "removal_seq": 405,
          "task": "web-w2",
          "board": "web",
          "kind": { "kind": "remove_tasks" },
          "by": "mipha",
          "at": "2026-12-14T15:00:00Z",
          "reason": "message search moved to ms-msg",
          "request_exclusion": false,
          "preview_digest": "sha256:5e0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8",
          "was_blocker": false,
          "work_state_at_apply": "active",
          "evidence_at_apply": {
            "board_target": { "kind": "unset" },
            "prs": [],
            "verified_in_candidate": { "status": "unknown", "reason": "target_unset" }
          }
        }
      ],
      "removal_exposures": [
        {
          "removal_seq": 405,
          "task": "web-w2",
          "board": "web",
          "request_exclusion": false,
          "removed_at_seq": 405,
          "watched_prs": {}
        }
      ],
      "redacted_counts": {},
      "redacted_removals": 0,
      "redacted_watched_prs": 0,
      "redacted_pending_disarms": 0,
      "redacted_late_merge_warnings": 0
    }
  ]
}
```

### 8.2 Fixture 2: `RemovalPreview` (3-Part Evidence Apart, Squash, Unattested Revert/Cherry-Pick, Open PR `readiness()`, Pre-PR Task, and Restricted Board Without Detail)

```json
{
  "schema_version": 1,
  "log_seq": 415,
  "boards_seq": 18,
  "milestone_seq": 398,
  "as_of": "2026-12-15T18:05:00Z",
  "milestone": "ms-k4p",
  "phase": "release_candidate",
  "request_exclusion": true,
  "preview_digest": "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a",
  "approval_required": true,
  "candidate_decision_required_boards": ["ants"],
  "candidate_invalidation_boards": ["ants"],
  "board_targets": {
    "ants": {
      "kind": "candidate",
      "version": "0.9.0-rc.1",
      "commit": "8318695e49b19c6230e6db515f89415061cab135"
    },
    "web": {
      "kind": "branch",
      "repo": "https://anthub.quangle.net/quang/ants-web",
      "branch": "main",
      "tip_sha": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
      "tip_as_of": "2026-12-15T17:58:00Z"
    },
    "hub": { "kind": "restricted" }
  },
  "items": [
    {
      "redacted": false,
      "task": "ants-a3",
      "board": "ants",
      "work_state": "candidate",
      "was_blocker": true,
      "affected_dependents": [{ "kind": "visible", "task": "web-w7", "board": "web", "state": "open" }],
      "evidence": {
        "board_target": {
          "kind": "candidate",
          "version": "0.9.0-rc.1",
          "commit": "8318695e49b19c6230e6db515f89415061cab135"
        },
        "prs": [
          {
            "pr_url": "https://anthub.quangle.net/quang/ants#199",
            "pr_state": "landed",
            "head": "aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111",
            "observable_arm": { "state": "unknown" },
            "landed": {
              "status": "known",
              "pr_url": "https://anthub.quangle.net/quang/ants#199",
              "repo": "https://anthub.quangle.net/quang/ants",
              "landing_commit": "bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222",
              "head": "aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111",
              "observed_at": "2026-12-15T17:10:00Z",
              "source": "forge_bus_state"
            },
            "contained": {
              "status": "known",
              "landing_commit": "bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222",
              "target": {
                "kind": "candidate",
                "version": "0.9.0-rc.1",
                "commit": "8318695e49b19c6230e6db515f89415061cab135"
              },
              "attested_by": "ganondorf",
              "observed_at": "2026-12-15T17:30:00Z",
              "recorded_at": "2026-12-15T17:31:00Z",
              "note": "git merge-base --is-ancestor on squash merge_sha; history only (revert/cherry-pick not proven)"
            }
          }
        ],
        "verified_in_candidate": {
          "status": "known",
          "target": {
            "kind": "candidate",
            "version": "0.9.0-rc.1",
            "commit": "8318695e49b19c6230e6db515f89415061cab135"
          },
          "verified_by": "quang",
          "observed_at": "2026-12-15T17:45:00Z",
          "recorded_at": "2026-12-15T17:45:05Z"
        }
      },
      "disarm_required_prs": [],
      "may_still_ship_warning": true,
      "allowed_actions": ["scope_only", "create_revert_tasks", "create_feature_disable_task", "cancel"]
    },
    {
      "redacted": false,
      "task": "ants-a4",
      "board": "ants",
      "work_state": "open_pr",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "board_target": {
          "kind": "candidate",
          "version": "0.9.0-rc.1",
          "commit": "8318695e49b19c6230e6db515f89415061cab135"
        },
        "prs": [
          {
            "pr_url": "https://anthub.quangle.net/quang/ants#204",
            "pr_state": "open",
            "head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
            "observable_arm": { "state": "armed" },
            "contained": { "status": "unknown", "reason": "landing_commit_unknown" }
          }
        ],
        "verified_in_candidate": { "status": "unknown", "reason": "not_named_in_verification" }
      },
      "disarm_required_prs": ["https://anthub.quangle.net/quang/ants#204"],
      "may_still_ship_warning": false,
      "allowed_actions": ["scope_only", "cancel"]
    },
    {
      "redacted": false,
      "task": "web-w2",
      "board": "web",
      "work_state": "merged",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "board_target": {
          "kind": "branch",
          "repo": "https://anthub.quangle.net/quang/ants-web",
          "branch": "main",
          "tip_sha": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
          "tip_as_of": "2026-12-15T17:58:00Z"
        },
        "prs": [
          {
            "pr_url": "https://github.com/quanghle/ants-web/pull/41",
            "pr_state": "landed",
            "observable_arm": { "state": "unknown" },
            "landed": {
              "status": "known",
              "pr_url": "https://github.com/quanghle/ants-web/pull/41",
              "repo": "https://github.com/quanghle/ants-web",
              "landing_commit": "dddd4444dddd4444dddd4444dddd4444dddd4444",
              "observed_at": "2026-12-15T16:00:00Z",
              "source": "task_log_link"
            },
            "contained": { "status": "unknown", "reason": "attestation_missing" }
          }
        ],
        "verified_in_candidate": { "status": "unknown", "reason": "candidate_not_pinned" }
      },
      "disarm_required_prs": [],
      "may_still_ship_warning": true,
      "allowed_actions": ["scope_only", "create_revert_tasks", "create_feature_disable_task", "cancel"]
    },
    {
      "redacted": false,
      "task": "web-w5",
      "board": "web",
      "work_state": "active",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "board_target": {
          "kind": "branch",
          "repo": "https://anthub.quangle.net/quang/ants-web",
          "branch": "main",
          "tip_sha": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
          "tip_as_of": "2026-12-15T17:58:00Z"
        },
        "prs": [],
        "verified_in_candidate": { "status": "unknown", "reason": "candidate_not_pinned" }
      },
      "disarm_required_prs": [],
      "may_still_ship_warning": false,
      "allowed_actions": ["scope_only", "cancel"]
    },
    {
      "redacted": true,
      "board": "hub",
      "work_state": "unknown",
      "evidence": { "status": "unknown" },
      "may_still_ship_warning": true,
      "allowed_actions": ["cancel"]
    }
  ]
}
```
*(In Fixture 2: `ants-a3` shows `landed`, `contained`, and `verified_in_candidate` strictly apart even with a pinned
candidate, with squash `head != landing_commit` and omitted `branch` rendering as `unknown`; `ants-a4` separates live
`observable_arm` from `disarm_required_prs`; `web-w2` shows an external-forge landed PR with unattested containment
staying `unknown` — never `excluded`; `web-w5` is a pre-PR active task with `prs: []` — never `NotMerged` — whose
`RemovalExposure` will still attach any PR linked before `Complete`; `hub` is redacted with `{ "status": "unknown" }`
and zero reason, task ID, PR URL, repo, branch, SHA, or timestamp detail.)*

### 8.2b Fixture 2b: `TaskRefusal::RemovalPreviewInvalidated` (Material Change Refusal + Restricted Board Redaction)

```json
{
  "outcome": "refused",
  "refusal": {
    "refusal": "removal_preview_invalidated",
    "milestone": "ms-k4p",
    "reasons": [
      { "reason": "board_target_changed", "board": "web" },
      { "reason": "pull_request_changed", "task": "ants-a4", "pr_url": "https://anthub.quangle.net/quang/ants#204" },
      { "reason": "containment_evidence_changed", "task": "ants-a3", "pr_url": "https://anthub.quangle.net/quang/ants#199" },
      { "reason": "restricted_board_changed", "board": "hub" }
    ]
  }
}
```

### 8.2c Fixture 2c: Persisted `RemovalExposure`, Disarm Lifecycle (`ObservedDisarmed` vs `AcceptedRisk`, Re-Arm Reopen), Pre-`Complete` Late Link, Closed PR, and Post-`Complete` `LateMergeWarning`

```json
{
  "milestone": {
    "id": "ms-k4p",
    "phase": "complete",
    "completed_seq": 460,
    "post_completion_exposure": true
  },
  "removal_exposures": [
    {
      "removal_seq": 420,
      "task": "ants-a4",
      "board": "ants",
      "request_exclusion": true,
      "removed_at_seq": 420,
      "watched_prs": {
        "https://anthub.quangle.net/quang/ants#204": {
          "pr_url": "https://anthub.quangle.net/quang/ants#204",
          "origin": "at_removal",
          "joined_seq": 420,
          "watch_state": { "state": "active" },
          "last_head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
          "last_arm": { "state": "unarmed", "reason": "cancelled" },
          "arm_since_resolution": "unarmed",
          "disarm": {
            "status": "resolved",
            "resolution": {
              "kind": "observed_disarmed",
              "pr_url": "https://anthub.quangle.net/quang/ants#204",
              "head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
              "by": "ganondorf",
              "observed_at": "2026-12-15T18:10:00Z",
              "recorded_at": "2026-12-15T18:10:05Z",
              "reason": "verified merge queue cancelled after anthub pr merge 204 --cancel"
            }
          }
        },
        "https://anthub.quangle.net/quang/ants#205": {
          "pr_url": "https://anthub.quangle.net/quang/ants#205",
          "origin": "at_removal",
          "joined_seq": 420,
          "watch_state": { "state": "active" },
          "last_head": "eeee5555eeee5555eeee5555eeee5555eeee5555",
          "last_arm": { "state": "unknown" },
          "disarm": {
            "status": "resolved",
            "resolution": {
              "kind": "accepted_risk",
              "pr_url": "https://anthub.quangle.net/quang/ants#205",
              "head_at_decision": "eeee5555eeee5555eeee5555eeee5555eeee5555",
              "arm_at_decision": { "state": "unknown" },
              "by": "quang",
              "decided_at": "2026-12-15T18:12:00Z",
              "reason": "external maintainer unavailable; keeping PR watched until close"
            }
          }
        },
        "https://anthub.quangle.net/quang/ants#206": {
          "pr_url": "https://anthub.quangle.net/quang/ants#206",
          "origin": "at_removal",
          "joined_seq": 420,
          "watch_state": { "state": "active" },
          "last_head": "1111000011110000111100001111000011110000",
          "last_arm": { "state": "armed" },
          "disarm": {
            "status": "pending",
            "since": "2026-12-15T18:20:00Z",
            "trigger": { "kind": "re_armed_on_forge", "arm": { "state": "armed" } }
          },
          "disarm_history": [
            {
              "kind": "observed_disarmed",
              "pr_url": "https://anthub.quangle.net/quang/ants#206",
              "head": "1111000011110000111100001111000011110000",
              "by": "ganondorf",
              "observed_at": "2026-12-15T18:05:00Z",
              "recorded_at": "2026-12-15T18:05:02Z",
              "reason": "seen unarmed before subsequent re-arm at same head"
            }
          ]
        },
        "https://anthub.quangle.net/quang/ants#207": {
          "pr_url": "https://anthub.quangle.net/quang/ants#207",
          "origin": "linked_before_complete",
          "joined_seq": 448,
          "watch_state": { "state": "active" },
          "last_head": "7777888877778888777788887777888877778888",
          "last_arm": { "state": "unknown" },
          "disarm": {
            "status": "pending",
            "since": "2026-12-15T18:25:00Z",
            "trigger": { "kind": "late_linked_pr" }
          }
        },
        "https://anthub.quangle.net/quang/ants#208": {
          "pr_url": "https://anthub.quangle.net/quang/ants#208",
          "origin": "at_removal",
          "joined_seq": 420,
          "watch_state": {
            "state": "landed",
            "at": "2026-12-15T19:00:00Z",
            "head": "8888999988889999888899998888999988889999",
            "merge_sha": "9999000099990000999900009999000099990000"
          },
          "last_head": "8888999988889999888899998888999988889999",
          "last_arm": { "state": "unknown" },
          "disarm": {
            "status": "pending",
            "since": "2026-12-15T18:00:00Z",
            "trigger": { "kind": "removal_requested_exclusion" }
          }
        },
        "https://anthub.quangle.net/quang/ants#209": {
          "pr_url": "https://anthub.quangle.net/quang/ants#209",
          "origin": "at_removal",
          "joined_seq": 420,
          "watch_state": { "state": "closed_without_landing", "at": "2026-12-15T18:30:00Z" },
          "last_head": "2222333322223333222233332222333322223333",
          "last_arm": { "state": "unknown" },
          "arm_since_resolution": "unarmed",
          "disarm": {
            "status": "resolved",
            "resolution": {
              "kind": "observed_disarmed",
              "pr_url": "https://anthub.quangle.net/quang/ants#209",
              "head": "2222333322223333222233332222333322223333",
              "by": "ganondorf",
              "observed_at": "2026-12-15T18:15:00Z",
              "recorded_at": "2026-12-15T18:15:02Z",
              "reason": "verified unarmed prior to closing PR without landing"
            }
          }
        }
      },
      "late_merges": [
        {
          "pr_url": "https://anthub.quangle.net/quang/ants#208",
          "repo": "https://anthub.quangle.net/quang/ants",
          "head": "8888999988889999888899998888999988889999",
          "merge_sha": "9999000099990000999900009999000099990000",
          "observed_at": "2026-12-15T19:00:00Z",
          "post_completion": true
        }
      ]
    }
  ],
  "post_completion_warnings": [
    {
      "board": "ants",
      "removal_seq": 420,
      "task": "ants-a4",
      "pr_url": "https://anthub.quangle.net/quang/ants#208",
      "repo": "https://anthub.quangle.net/quang/ants",
      "head": "8888999988889999888899998888999988889999",
      "merge_sha": "9999000099990000999900009999000099990000",
      "observed_at": "2026-12-15T19:00:00Z",
      "post_completion": true,
      "allowed_actions": ["scope_only_ack", "create_revert_tasks", "create_feature_disable_task"]
    }
  ]
}
```

### 8.3 Fixture 3: Redacted `TaskWhySnapshot` (with `ProjectedNotReady` + `FocusHold`)

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "boards_seq": 18,
  "as_of": "2026-12-14T18:00:00Z",
  "task": "web-w4",
  "board": "web",
  "ready_reasons": [
    {
      "reason": "blocked_by",
      "blocker": { "kind": "restricted", "board": "hub", "state": "open" }
    }
  ],
  "focus_hold": {
    "hold": "frozen",
    "milestone": "ms-k4p",
    "milestone_name": "Sign-up on the host",
    "phase": "release_candidate"
  },
  "dispatch_rank": null,
  "waiting_on_prereqs": [
    { "kind": "restricted", "board": "hub", "state": "open" }
  ]
}
```

### 8.4 Fixture 4: `PullThreadsSnapshot` (`TaskReadOp::PullThreads`, Preserving `PullLink` / `pulls::resolve` + `Unlinked::Restricted` — G1)

Request input (`TaskReadOp::PullThreads`):

```json
{
  "links": [
    {
      "task": "ants-a1",
      "thread": "01a27594-4bcd-769d-ace1-3bba79a4f0a9"
    },
    {
      "task": "ants-a2"
    },
    {
      "task": "ants-a1",
      "thread": "01a27500-0000-7000-8000-000000000099"
    },
    {
      "task": "hub-999",
      "thread": "01a27511-0000-7000-8000-000000000088"
    },
    {
      "thread": "01a27522-0000-7000-8000-000000000077"
    }
  ]
}
```

Response (`PullThreadsSnapshot`, positional 1:1 with `links` for restricted web viewer `alice` where `hub` is
`WebRestricted`):

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "boards_seq": 18,
  "as_of": "2026-12-14T18:00:00Z",
  "results": [
    {
      "threads": [
        {
          "thread": "01a27594-4bcd-769d-ace1-3bba79a4f0a9",
          "tie": "task",
          "assignee": {
            "kind": "ant",
            "ant": "ganondorf-wire"
          },
          "channel": "ants-tasks"
        }
      ]
    },
    {
      "threads": [
        {
          "thread": "01a27580-1111-7000-8000-000000000001",
          "tie": "task",
          "assignee": {
            "kind": "ant",
            "ant": "ganondorf-cli"
          },
          "channel": "ants-tasks"
        },
        {
          "thread": "01a27590-2222-7000-8000-000000000002",
          "tie": "task",
          "assignee": {
            "kind": "ant",
            "ant": "ganondorf-cli"
          },
          "channel": "ants-tasks"
        }
      ]
    },
    {
      "threads": [],
      "unlinked": "not_task_thread"
    },
    {
      "threads": [],
      "unlinked": "restricted"
    },
    {
      "threads": [
        {
          "thread": "01a27522-0000-7000-8000-000000000077",
          "tie": "branch"
        }
      ]
    }
  ]
}
```

*(Index `[2]` proves a task + non-matching branch thread returns `not_task_thread` and NEVER falls back to `branch`.
Index `[3]` proves ANY task ID on restricted board `hub` returns `restricted` regardless of whether `hub-999` exists,
and NEVER falls back to `branch`. Index `[4]` resolves locally in single-link `Client::pull_threads` without hitting
the keeper, and resolves identically inside a batch. `None` fields are left out, as the existing
`skip_serializing_if = "Option::is_none"` attributes on `PullLink`, `LinkedThread` and `PullThreads` write them.)*

### 8.5 Fixture 5: `MilestoneListSnapshot` (`TaskReadOp::ListMilestones` — G5)

Queried with `ListMilestonesQuery { board: None, phase: None, include_completed: false, cursor: None, limit: None }`
by web viewer `alice`, at Fixture 1's `log_seq: 412`. This is the v1 shape (`§5.2`): every board is readable, and
there is no `boards_seq` or `viewer.restricted_boards`. Each `ms-k4p` board entry carries the same `target`,
`candidate`, `ready`, `not_ready_reasons` and `counts` as that board's detail entry, and `overall` equals Fixture 1's
(`§7.1` G5). For `ants` and `web` that is Fixture 1 as written. §8.1 still prints `hub` restricted, so `hub`'s
`target` here (branch `main` of `https://anthub.quangle.net/quang/anthub`, no tip) is the value `.4` gives `hub` in
v1's Fixture 1 in `crates/ants-proto/tests/fixtures/milestones/`, where list and detail are checked equal. `web` has no target on `ms-msg`:

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "as_of": "2026-12-15T18:00:00Z",
  "viewer": { "by": "alice", "web": true },
  "filter": { "board": null, "phase": null, "include_completed": false },
  "board_focuses": [
    {
      "board": "ants",
      "readable": true,
      "active_focus": "ms-k4p",
      "active_focus_name": "Sign-up on the host",
      "spillover": false,
      "backlog": false
    },
    {
      "board": "hub",
      "readable": true,
      "active_focus": "ms-k4p",
      "active_focus_name": "Sign-up on the host",
      "spillover": false,
      "backlog": false
    },
    {
      "board": "web",
      "readable": true,
      "active_focus": "ms-msg",
      "active_focus_name": "Messages first",
      "spillover": false,
      "backlog": false
    }
  ],
  "milestones": [
    {
      "milestone": {
        "id": "ms-k4p",
        "name": "Sign-up on the host",
        "owner_board": "ants",
        "phase": "release_candidate",
        "release_path": true,
        "frozen_at": "2026-12-14T16:00:00Z"
      },
      "overall": {
        "ready": false,
        "not_ready_boards": ["ants", "hub"],
        "pending_disarms": 0,
        "late_merge_warnings": 0,
        "counts": {
          "original_committed": 20,
          "added_after_activation": 2,
          "completed_from_original": 12,
          "completed_total": 13,
          "failed_not_delivered": 1,
          "removed_from_original": 1,
          "removed_added": 0,
          "carried_over_from_original": 1,
          "carried_over_added": 0,
          "remaining_open": 6,
          "blockers_total": 6,
          "blockers_done": 4,
          "blockers_failed": 0,
          "blockers_unlanded_or_review": 2,
          "pending_reviews": 2
        }
      },
      "boards": [
        {
          "board": "ants",
          "readable": true,
          "participation": "accepted",
          "local_owner": "ganondorf",
          "release_version": "0.9.0",
          "target": {
            "kind": "candidate",
            "version": "0.9.0-rc.1",
            "commit": "8318695e49b19c6230e6db515f89415061cab135"
          },
          "focus": { "status": "focused", "spillover": false, "backlog": false },
          "candidate": {
            "version": "0.9.0-rc.1",
            "commit": "8318695e49b19c6230e6db515f89415061cab135",
            "verified": true,
            "signed_off": false,
            "invalidated": null
          },
          "ready": false,
          "not_ready_reasons": [
            { "code": "blocker_open", "count": 1 },
            { "code": "candidate_not_signed_off", "version": "0.9.0-rc.1" }
          ],
          "counts": {
            "original_committed": 9, "added_after_activation": 1,
            "completed_from_original": 7, "completed_total": 7,
            "failed_not_delivered": 0, "removed_from_original": 0, "removed_added": 0,
            "carried_over_from_original": 0, "carried_over_added": 0, "remaining_open": 3,
            "blockers_total": 3, "blockers_done": 2, "blockers_failed": 0,
            "blockers_unlanded_or_review": 1, "pending_reviews": 1
          }
        },
        {
          "board": "hub",
          "readable": true,
          "participation": "accepted",
          "local_owner": "daruk",
          "release_version": "1.4.0",
          "target": {
            "kind": "branch",
            "repo": "https://anthub.quangle.net/quang/anthub",
            "branch": "main"
          },
          "focus": { "status": "focused", "spillover": false, "backlog": false },
          "candidate": null,
          "ready": false,
          "not_ready_reasons": [
            { "code": "blocker_open", "count": 1 },
            { "code": "candidate_missing" }
          ],
          "counts": {
            "original_committed": 6, "added_after_activation": 0,
            "completed_from_original": 4, "completed_total": 4,
            "failed_not_delivered": 0, "removed_from_original": 0, "removed_added": 0,
            "carried_over_from_original": 0, "carried_over_added": 0, "remaining_open": 2,
            "blockers_total": 2, "blockers_done": 1, "blockers_failed": 0,
            "blockers_unlanded_or_review": 1, "pending_reviews": 1
          }
        },
        {
          "board": "web",
          "readable": true,
          "participation": "accepted",
          "local_owner": "mipha",
          "release_version": null,
          "target": {
            "kind": "branch",
            "repo": "https://anthub.quangle.net/quang/ants-web",
            "branch": "main",
            "tip_sha": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
            "tip_as_of": "2026-12-15T17:55:00Z"
          },
          "focus": { "status": "pending", "active_focus": "ms-msg", "spillover": false, "backlog": false },
          "candidate": null,
          "ready": true,
          "not_ready_reasons": [],
          "counts": {
            "original_committed": 5, "added_after_activation": 1,
            "completed_from_original": 1, "completed_total": 2,
            "failed_not_delivered": 1, "removed_from_original": 1, "removed_added": 0,
            "carried_over_from_original": 1, "carried_over_added": 0, "remaining_open": 1,
            "blockers_total": 1, "blockers_done": 1, "blockers_failed": 0,
            "blockers_unlanded_or_review": 0, "pending_reviews": 0
          }
        }
      ]
    },
    {
      "milestone": {
        "id": "ms-msg",
        "name": "Messages first",
        "owner_board": "web",
        "phase": "active",
        "release_path": false,
        "frozen_at": null
      },
      "overall": {
        "ready": false,
        "not_ready_boards": ["web"],
        "pending_disarms": 0,
        "late_merge_warnings": 0,
        "counts": {
          "original_committed": 4,
          "added_after_activation": 0,
          "completed_from_original": 3,
          "completed_total": 3,
          "failed_not_delivered": 0,
          "removed_from_original": 0,
          "removed_added": 0,
          "carried_over_from_original": 0,
          "carried_over_added": 0,
          "remaining_open": 1,
          "blockers_total": 2,
          "blockers_done": 1,
          "blockers_failed": 0,
          "blockers_unlanded_or_review": 1,
          "pending_reviews": 0
        }
      },
      "boards": [
        {
          "board": "web",
          "readable": true,
          "participation": "accepted",
          "local_owner": "mipha",
          "release_version": null,
          "target": { "kind": "unset" },
          "focus": { "status": "focused", "spillover": false, "backlog": false },
          "candidate": null,
          "ready": false,
          "not_ready_reasons": [{ "code": "blocker_open", "count": 1 }],
          "counts": {
            "original_committed": 4, "added_after_activation": 0,
            "completed_from_original": 3, "completed_total": 3,
            "failed_not_delivered": 0, "removed_from_original": 0, "removed_added": 0,
            "carried_over_from_original": 0, "carried_over_added": 0, "remaining_open": 1,
            "blockers_total": 2, "blockers_done": 1, "blockers_failed": 0,
            "blockers_unlanded_or_review": 1, "pending_reviews": 0
          }
        }
      ]
    }
  ],
  "total": 2,
  "truncated": false,
  "next_cursor": null
}
```

### 8.6 Fixture 6: Wire Envelope Correlation (`TaskReadRequest` / `TaskReadReply`) & Definitive Denial (`TaskReadDenial` — G2, G6)

Same-human web request (published to `ants.taskread.alice.web` after subscribing to `_INBOX.alice.taskread.web`) and
definitive restriction reply (published by keeper to `_INBOX.alice.taskread.web`, echoing `request_id`):

```json
{
  "request": {
    "id": "01a275e1-1111-7000-8000-000000000001",
    "by": "alice",
    "route": "web",
    "op": { "kind": "task_why", "task": "hub-42" },
    "requested_at": "2026-12-14T18:00:00Z",
    "expires_at": "2026-12-14T18:00:30Z"
  },
  "reply": {
    "request_id": "01a275e1-1111-7000-8000-000000000001",
    "by": "alice",
    "route": "web",
    "outcome": "denied",
    "denial": "restricted",
    "board": "hub"
  }
}
```

*(A concurrent tab of `alice` waiting on `request_id: "01a275e1-2222-..."` on `_INBOX.alice.taskread.web` ignores this
reply and continues waiting within its remaining deadline budget. Upon receiving `"outcome": "denied", "denial":
"restricted"`, `ants-client` returns `Ok(ReadOutcome::Denied(TaskReadDenial::Restricted { board: "hub" }))`,
instructing Web to drop any previously cached view of `hub-42` even if `log_seq` did not change.)*

### 8.7 Fixture 7: Authorized `MilestoneSnapshot` Removal History, Exposure, and Post-`Complete` State (Web Detail — G4)

A complete `MilestoneSnapshot` (the deserialization fixture `.4` places beside Fixture 1) for
`ShowMilestoneQuery { milestone: "ms-r7q", board: None, task_scope: Open, cursor: None, limit: None }`, read by
restricted web viewer `alice` after the two-board milestone `ms-r7q` completed (`completed_seq: 460`); both boards now
wait on `ms-k4p`. Board `ants` removed `ants-a4` (with an open PR, later landed) and `ants-a6` (no PR yet, still tracked)
with `request_exclusion: true` at `removal_seq: 420`, under `quang`'s approval and decision on `ants`'s pinned
candidate `0.8.2-rc.1` (which the removal voided; `0.8.2` was recorded and verified after it); `hub` removed two tasks,
one whose PR is still armed and one whose PR landed after `Complete`. Task rows are empty because no scoped task is
open; removal history and exposure are returned whole regardless of `task_scope`. The `ants` exposure of `ants-a4` holds only PR `#208`; Fixture 2c shows every
watch and disarm state of one exposure.

```json
{
  "schema_version": 1,
  "log_seq": 470,
  "boards_seq": 18,
  "as_of": "2026-12-15T19:05:00Z",
  "viewer": {
    "by": "alice",
    "web": true,
    "restricted_boards": [
      "hub"
    ]
  },
  "filter": {
    "board": null,
    "task_scope": "open"
  },
  "milestone": {
    "id": "ms-r7q",
    "name": "Sign-in hardening",
    "owner_board": "ants",
    "phase": "complete",
    "release_path": true,
    "frozen_at": "2026-12-13T12:00:00Z",
    "completed_seq": 460,
    "post_completion_exposure": true
  },
  "overall": {
    "ready": true,
    "not_ready_boards": [],
    "pending_disarms": 1,
    "late_merge_warnings": 2,
    "counts": {
      "original_committed": 15,
      "added_after_activation": 1,
      "completed_from_original": 11,
      "completed_total": 12,
      "failed_not_delivered": 0,
      "removed_from_original": 4,
      "removed_added": 0,
      "carried_over_from_original": 0,
      "carried_over_added": 0,
      "remaining_open": 0,
      "blockers_total": 5,
      "blockers_done": 5,
      "blockers_failed": 0,
      "blockers_unlanded_or_review": 0,
      "pending_reviews": 0
    }
  },
  "boards": [
    {
      "board": "ants",
      "readable": true,
      "participation": "accepted",
      "local_owner": "ganondorf",
      "release_version": "0.8.2",
      "target": {
        "kind": "candidate",
        "version": "0.8.2",
        "commit": "8318695e49b19c6230e6db515f89415061cab135"
      },
      "focus": {
        "status": "pending",
        "active_focus": "ms-k4p",
        "spillover": false,
        "backlog": false
      },
      "candidate": {
        "version": "0.8.2",
        "commit": "8318695e49b19c6230e6db515f89415061cab135",
        "verified": true,
        "signed_off": true,
        "invalidated": null
      },
      "ready": true,
      "not_ready_reasons": [],
      "counts": {
        "original_committed": 9,
        "added_after_activation": 1,
        "completed_from_original": 7,
        "completed_total": 8,
        "failed_not_delivered": 0,
        "removed_from_original": 2,
        "removed_added": 0,
        "carried_over_from_original": 0,
        "carried_over_added": 0,
        "remaining_open": 0,
        "blockers_total": 3,
        "blockers_done": 3,
        "blockers_failed": 0,
        "blockers_unlanded_or_review": 0,
        "pending_reviews": 0
      },
      "tasks_scope": "open",
      "tasks_total": 0,
      "tasks_truncated": false,
      "next_cursor": null,
      "tasks": [],
      "redacted_counts": {},
      "removal_records": [
        {
          "removal_seq": 420,
          "task": "ants-a4",
          "board": "ants",
          "kind": {
            "kind": "remove_tasks"
          },
          "by": "ganondorf",
          "at": "2026-12-15T18:00:00Z",
          "reason": "deferred to 0.10: sign-up throttling not ready",
          "request_exclusion": true,
          "preview_digest": "sha256:1c4f0e9d8b7a6c5d4e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d",
          "was_blocker": false,
          "work_state_at_apply": "open_pr",
          "evidence_at_apply": {
            "board_target": {
              "kind": "candidate",
              "version": "0.8.2-rc.1",
              "commit": "8318695e49b19c6230e6db515f89415061cab135"
            },
            "prs": [
              {
                "pr_url": "https://anthub.quangle.net/quang/ants#208",
                "pr_state": "open",
                "head": "8888999988889999888899998888999988889999",
                "observable_arm": {
                  "state": "unknown"
                },
                "contained": {
                  "status": "unknown",
                  "reason": "landing_commit_unknown"
                }
              }
            ],
            "verified_in_candidate": {
              "status": "unknown",
              "reason": "attestation_missing"
            }
          },
          "approval": {
            "by": "quang",
            "at": "2026-12-15T17:58:00Z"
          },
          "candidate_decision": {
            "version": "0.8.2-rc.1",
            "commit": "8318695e49b19c6230e6db515f89415061cab135",
            "by": "quang",
            "at": "2026-12-15T17:58:00Z",
            "reason": "void rc.1; rebuild 0.8.2 without sign-up throttling"
          }
        },
        {
          "removal_seq": 420,
          "task": "ants-a6",
          "board": "ants",
          "kind": {
            "kind": "remove_tasks"
          },
          "by": "ganondorf",
          "at": "2026-12-15T18:00:00Z",
          "reason": "deferred to 0.10: sign-up throttling not ready",
          "request_exclusion": true,
          "preview_digest": "sha256:1c4f0e9d8b7a6c5d4e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d",
          "was_blocker": false,
          "work_state_at_apply": "active",
          "evidence_at_apply": {
            "board_target": {
              "kind": "candidate",
              "version": "0.8.2-rc.1",
              "commit": "8318695e49b19c6230e6db515f89415061cab135"
            },
            "prs": [],
            "verified_in_candidate": {
              "status": "unknown",
              "reason": "attestation_missing"
            }
          },
          "approval": {
            "by": "quang",
            "at": "2026-12-15T17:58:00Z"
          },
          "candidate_decision": {
            "version": "0.8.2-rc.1",
            "commit": "8318695e49b19c6230e6db515f89415061cab135",
            "by": "quang",
            "at": "2026-12-15T17:58:00Z",
            "reason": "void rc.1; rebuild 0.8.2 without sign-up throttling"
          }
        }
      ],
      "removal_exposures": [
        {
          "removal_seq": 420,
          "task": "ants-a4",
          "board": "ants",
          "request_exclusion": true,
          "removed_at_seq": 420,
          "watched_prs": {
            "https://anthub.quangle.net/quang/ants#208": {
              "pr_url": "https://anthub.quangle.net/quang/ants#208",
              "origin": "at_removal",
              "joined_seq": 420,
              "watch_state": {
                "state": "landed",
                "at": "2026-12-15T19:00:00Z",
                "head": "8888999988889999888899998888999988889999",
                "merge_sha": "9999000099990000999900009999000099990000"
              },
              "last_head": "8888999988889999888899998888999988889999",
              "last_arm": {
                "state": "unknown"
              },
              "disarm": {
                "status": "pending",
                "since": "2026-12-15T18:00:00Z",
                "trigger": {
                  "kind": "removal_requested_exclusion"
                }
              }
            }
          },
          "late_merges": [
            {
              "pr_url": "https://anthub.quangle.net/quang/ants#208",
              "repo": "https://anthub.quangle.net/quang/ants",
              "head": "8888999988889999888899998888999988889999",
              "merge_sha": "9999000099990000999900009999000099990000",
              "observed_at": "2026-12-15T19:00:00Z",
              "post_completion": true
            }
          ]
        },
        {
          "removal_seq": 420,
          "task": "ants-a6",
          "board": "ants",
          "request_exclusion": true,
          "removed_at_seq": 420,
          "watched_prs": {}
        }
      ],
      "redacted_removals": 0,
      "redacted_watched_prs": 0,
      "redacted_pending_disarms": 0,
      "redacted_late_merge_warnings": 0
    },
    {
      "board": "hub",
      "readable": false,
      "participation": "accepted",
      "local_owner": "daruk",
      "release_version": "1.3.0",
      "target": {
        "kind": "restricted"
      },
      "focus": {
        "status": "pending",
        "active_focus": "ms-k4p",
        "spillover": false,
        "backlog": false
      },
      "candidate": null,
      "ready": true,
      "not_ready_reasons": [],
      "counts": {
        "original_committed": 6,
        "added_after_activation": 0,
        "completed_from_original": 4,
        "completed_total": 4,
        "failed_not_delivered": 0,
        "removed_from_original": 2,
        "removed_added": 0,
        "carried_over_from_original": 0,
        "carried_over_added": 0,
        "remaining_open": 0,
        "blockers_total": 2,
        "blockers_done": 2,
        "blockers_failed": 0,
        "blockers_unlanded_or_review": 0,
        "pending_reviews": 0
      },
      "tasks_scope": "open",
      "tasks_total": 0,
      "tasks_truncated": false,
      "next_cursor": null,
      "tasks": [],
      "redacted_counts": {},
      "removal_records": [],
      "removal_exposures": [],
      "redacted_removals": 2,
      "redacted_watched_prs": 2,
      "redacted_pending_disarms": 1,
      "redacted_late_merge_warnings": 1
    }
  ],
  "post_completion_warnings": [
    {
      "board": "ants",
      "removal_seq": 420,
      "task": "ants-a4",
      "pr_url": "https://anthub.quangle.net/quang/ants#208",
      "repo": "https://anthub.quangle.net/quang/ants",
      "head": "8888999988889999888899998888999988889999",
      "merge_sha": "9999000099990000999900009999000099990000",
      "observed_at": "2026-12-15T19:00:00Z",
      "post_completion": true,
      "allowed_actions": [
        "scope_only_ack",
        "create_revert_tasks",
        "create_feature_disable_task"
      ]
    }
  ]
}
```

*(`ants-a4`'s record keeps the evidence of apply — PR `#208` open, containment unknown — while its exposure shows the
later landing; neither proves exclusion. `ants-a6` is tracked with no PR: a PR linked before `Complete` would join its
exposure, one linked after `Complete` belongs to the later milestone. `hub`'s post-completion landing is counted in
`redacted_late_merge_warnings` and drives `post_completion_exposure`, but its warning is not listed; its target and
candidate are withheld (`§5.2`). `overall.pending_disarms` counts outstanding disarms on active watches only: `hub`'s
armed PR (`1`); `ants-a4`'s pending disarm on `#208` stays on its landed watch for audit but no longer counts.
`overall.late_merge_warnings` is `2` (`ants` and `hub`).)*

### 8.8 Consumer Review Reference Checklists (Reconciled for `ants-nu3.3` and `ants-6lu`)

- **For `hub-m77` (Anthub lead & spec owner — re-review against `ants-nu3.3.2` `8095ec97` + `ants-du1` `ae459d1c`):**
  1. Confirm **zero Anthub changes block `ants-nu3` v1** (`ants` makes zero forge HTTP/RPC or git calls; missing optional fields degrade to `Unknown`; all forge actions stay external).
  2. Confirm `§6.1` target binding (`repo` + `branch` + resolved `tip.{sha, as_of}` or pinned candidate `(version, commit)`) and 3-part evidence (`Landed` using `merge_sha` for squash and still shown beside a candidate; `Contained` history-only via authorized `AttestContainment`, noting revert/cherry-pick non-exclusion; `VerifiedInCandidate` via `VerifyCandidate`).
  3. Confirm `§6.5` consumes shipped `ForgePull::readiness()` (`ae459d1c`, `forge.rs:436-568`) directly from fresh KV state (never inferring from `ANTS_FORGE` events; obsolete `auto_merge`/`ForgeChange::Disarmed` proposals removed), and review the sole remaining optional post-v1 bus extension (`ForgePull.base_branch: Option<String>`).
  4. Confirm `§6.2`–`§6.4` preview binding vs advisory boundary, Anthub cancel semantics (no expected-head/arm-revision/durable-hold; `Unarmed(Cancelled)` never auto-resolves `Pending`), `ObservedDisarmed` vs `AcceptedRisk` shown apart, reopen on re-arm or new head, pre-PR task tracking + pre-`Complete` late PR links (ignoring post-`Complete` links), and post-`Complete` `LateMergeWarning` without reopening `Complete`.
- **For `web-l2j` / `ants-6lu` / `web-3g7` (Ants Web lead & architect):**
  1. Confirm Fixtures 1–3, 5–7 (`MilestoneSnapshot` with complete open rows, pending reviews, dependencies and snake_case
     `dispatch_rank`; `RemovalPreview`; `RemovalPreviewInvalidated`; persisted `RemovalExposure`; `TaskWhySnapshot`;
     `MilestoneListSnapshot`;
     `TaskReadRequest` / `TaskReadReply` denial and correlation; and the G4 detail of Fixture 7) cover G1–G6 for `web-3g7`.
  2. Confirm G4: `MilestoneBoardSnapshot.{target, removal_records, removal_exposures}` and
     `MilestoneSnapshot.milestone.post_completion_exposure` and `MilestoneSnapshot.post_completion_warnings` (`§7.1`),
     with `evidence_at_apply` frozen at apply and the live exposure shown beside it, returned whole on every page.
  3. Confirm no field depends on board visibility: v1 restricts no board (§5.2), so `Unlinked::Restricted`,
     `EvidenceTarget::Restricted`, `RemovalPreviewItem::Redacted`, `RestrictedBoardChanged`, `TaskReadDenial::Restricted`
     and the `redacted_*` counts wait for a future visibility design, and Fixture 4 (`PullThreads`) is not consumed:
     `Client::pull_threads` stays local (§5.3).
  4. Confirm `Capabilities::taskread` beside `tasks_read`, which stays (hiding the milestone views and offering renewal
     on v4 credentials with zero version gate), and typed `ReadOutcome<T>` cleanly separates
     definitive denial/restriction from transient transport errors.
  5. Confirm read-only web parity (`docs/spec/clients.md:74-77, 141-143`) via `ants-client` `wasm32` over
     `ants.taskread.<human>.web` (`_INBOX.<human>.taskread.web`, correlated by `request_id`) joining unreleased
     `PERMISSIONS_VERSION = 5` (`§12` item 1; bumps to 6 only if a tag carrying 5 ships before `.4` lands). v5 keeps
     every raw read `ants-iun` gave the web, so there is no web cutover or migration (`§5.3`); `web-3g7` verifies the
     v5 grants live before hub deployment.

---

## 9. Failure, Restart, and Recovery Matrix

| Failure / Race Case | Behavior & Recovery |
|---|---|
| **Keeper crashes after primary append during `Activate` / `Leave` / `Complete` / `CarryOver` / `RemoveTasks` (revert/disable) / `Closed(duplicate_of)`** | Next keeper runs `catch_up()` + `reconcile_pending()` **before** `view.stored()`, `decide()`, `answer_read()`, or `queue::sync`. All multi-key ops carry durable `PendingOp` (with pre-allotted `FollowUpSpec { id, draft }` for follow-ups, `explicit_dependents` + `parent_blocks_targets` for duplicates, and `ClearFocus`/`AutoFocus` for focus). Client retries same `request.id` and gets the complete `MilestoneApplied` / `Applied` outcome (including `outstanding_disarms`). |
| **Queue sync fails after focus switch, freeze, or scope edit commits (or lead races a freeze → unhold cycle)** | `TASKS_BUCKET` holds authoritative state and a deterministic `policy_seq(T)` per task (§4.2). Stale `AttemptStarted` fails (`MilestoneHeld` or `QueueStale`); stale non-live `Stalled` fails (`MilestoneHeld` if held, or `QueueStale` if `stalled.focus_seq != Some(policy_seq(T))`, preserving parked wait-deadline stalls where `focus_seq: None`). A failed queue write has the next one write the queue whole, and 60s `Keeper::repair` rebuilds the whole queue. |
| **Missed delete during freeze followed by unhold / restart** | `queue::write` preserves `old.since` only when `old.focus_seq == policy_seq(T)` (`§4.2`, as built). The unhold moved `policy_seq(T)` past the stale entry's, so a missed freeze delete followed by unhold (even across restart) resets `since = now`, preventing immediate false stalls. |
| **Two keepers race `Activate` / `SetFocus` / `AttemptStarted` or process `[focus@100, note@101]` in 1 vs 2 batches** | Both append to `TASKS_BUCKET` expecting `view.upto`; loser catches up and re-runs `decide()`. Because `policy_seq(T)` is a pure function of record sequences that `DirectKv::append` pins (§4.2), 1-batch, 2-batch, and cold-restart keepers all compute the exact same value (`100`). |
| **Any bound preview field changes before removal apply (PR state/head/merge_sha/arm, incoming dep, board target/tip, containment attestation, candidate, or `request_exclusion`)** | Keeper recomputes live `preview_digest` from `TASKS_BUCKET` + fresh `FORGE_STATE_BUCKET` under `view.upto` CAS; mismatch refuses apply with `TaskRefusal::RemovalPreviewInvalidated { milestone, reasons }` (redacted to `RestrictedBoardChanged` on unreadable boards), requiring fresh preview + fresh approval. Advisory heartbeat ticks (`ForgeMeta.{put_at, covered}` within `< 5m`) and unrelated edits never invalidate. |
| **PR linked to a removed task after apply — before vs after `Complete` (including crash mid-link)** | `RemovalExposure` is persisted on every removal even with 0 PRs. When `TaskChange::Linked(PullRequest)` commits while `M.completed_seq.is_none()`, `<T.key()>` stores durable `PendingRemovalWatch`; `reconcile_pending()` (which runs before `Complete`, `decide()`, and `answer_read()`) appends idempotent `RemovalPrWatchAdded` to `_m.id.<M>` (opening `DisarmStatus::Pending { LateLinkedPr }` if `request_exclusion`, or immediately recording `RemovalLateMergeObserved` if `merged.is_some()`). Links at `seq >= M.completed_seq` create no watch on `M` and belong to the later milestone alone. |
| **External Anthub cancel races landing, fails/denies, or PR re-arms / pushes new head after `ResolveDisarm` (including across restart)** | If landing wins before apply/resolve: refused (`RemovalPreviewInvalidated` / `PullAlreadyLanded`), surfacing merged-work choices. Denied or indeterminate external cancel leaves disarm `Pending` (and live KV `Unarmed(Cancelled)` alone never auto-resolves `Pending`). On external/stale forges with no fresh bus head, `ObservedDisarmed` accepts the actor's newer 40-hex `head` and updates `last_head`. On any later fresh `Open` observation with a new `head` (`HeadChanged` wins if both new head and `Armed`/`Queued` arrive together) or an observed `Unarmed -> Armed|Queued` re-arm edge tracked via `arm_since_resolution` (`Unknown`/stale gaps neither make nor break the edge; `Armed -> Queued` is not a re-arm; `Armed -> Unarmed -> Armed` reopens `AcceptedRisk`), `waits.rs` / `Keeper::repair()` appends idempotent `RemovalDisarmReopened`, preserves prior resolution in `disarm_history`, and sends one deduped lead notice. |
| **Watched PR merges AFTER keeper's last `FORGE_STATE_BUCKET` read (or bus publication arrives after `Complete`)** | `RemovalExposure.watched_prs` persists on `_m.id.<M>` and is reconciled by `keeper/forge/waits.rs` and `Keeper::repair()` across **all phases (`Complete` included)** until each PR is `Landed`: one `ClosedWithoutLanding` is still watched, as it can be reopened (§6.4 T4). Late landing appends idempotent `RemovalLateMergeObserved`: before `Complete`, invalidates `B.candidate` (`ready: false`) and surfaces `ResolveLateMerge`; after `Complete`, keeps `phase == Complete` (never reopens or re-focuses), leaves `B`'s finished candidate record intact (never setting `candidate.invalidated`), sets `post_completion_exposure: true` + `post_completion_warnings` shown alongside it, emits one deduped lead notice, and permits `ResolveLateMerge` by `manages_board(by, B)`. |
| **`FORGE_STATE_BUCKET` missing (no forge), announcement stale (`>= 5m`), external host, malformed readiness, or `ForgeArm::Unknown`** | Removal preview reports `observable_arm: Unknown` (never `"left to do"`), `landed` still reports from `MergedPull` with `branch: None` (unknown), `contained` and `verified_in_candidate` evaluate independently from authorized `_m.id.<M>` records (mutable branch-tip containment expires at `BRANCH_TIP_FRESH = 15m`), and `ForgeArm::Unknown` / stale state neither clears `Pending` nor falsely reopens resolved disarms (`ae459d1c`). Never crashes, never blocks planning/dispatch. |
| **Full colony / keeper / client restart** | `View::start` loads all tasks, `_m.id.*`, and `_m.focus` from `TASKS_BUCKET` in one `lasts(">")` pass and rebuilds `task_milestone` + `removed_exposures` indexes; `reconcile_pending()` finishes any interrupted multi-key op (including `PendingRemovalWatch`); `queue::rebuild` restores `TASK_QUEUE_BUCKET`; `Keeper::repair()` converges all active PR watches idempotently; CLI, `ants chat`, MCP, and Web all read the exact same `log_seq` reprojected snapshot under identical rights, including removal history (`removal_records`), exposures, and post-completion warnings folded from `_m.id.<M>`. |
| **Concurrent tabs/devices of the same human calling `taskread` simultaneously** | Each `ants-client` call subscribes to `_INBOX.<human>.taskread.web` before publishing, carries a unique UUIDv7 `request_id`, ignores non-matching/relayed replies within its remaining `TASKREAD_WAIT` budget, and resolves its exact `TaskReadReply`. Human CLI traffic stays isolated on `_PERSON.<human>.taskread`. |

---

## 10. Surfaces (`docs/spec/clients.md`)

Confirmed surface implementation order: **`.11` (`ants chat` Work views)** → **`.12` (CLI + `/milestone` slash commands
and `tui/parity.rs` mappings)** → **`.13` (MCP tools)**. All rendering of targets, 3-part evidence, disarm states, and
exposure summaries uses shared `wasm32`-clean helpers in `crates/ants-client/src/milestones.rs` (`docs/spec/clients.md:74-77, 141-143`), with untrusted text scrubbed via `ants_proto::text` on terminal surfaces.

| Surface | Offering | Parity & Verification |
|---|---|---|
| **`ants chat` Work views (`.11`) & `/milestone` (`.12`) (`crates/ants-operator/src/tui/`)** | `.11` adds the Milestones Work view: board-local and combined progress, original commitment vs added/completed/failed/removed/carried over, focus & owner, independent release versions and per-board targets (`repo@branch` + tip `as_of`, or pinned candidate `version@commit`), blockers, pending reviews, dependencies, readiness, hold reasons, dedicated **Removal Watch & Forge Actions** panel showing what removal leaves to do or watch on a forge (`docs/spec/clients.md:75-76`: pending & reopened disarms with trigger/history, `ObservedDisarmed` vs `AcceptedRisk` strictly apart, `observable_arm` separate from `left to do`, pre-PR tracked tasks, and late/post-`Complete` warnings without reopening `Complete`), removal preview modal rendering `Landed`, `Contained` (history-only), and `VerifiedInCandidate` apart with explicit non-exclusion notice (auto-reloading fresh preview and clearing confirmation on `RemovalPreviewInvalidated`), and explicit target/containment/disarm/candidate actions. `.12` wires `/milestone` slash commands (`/milestone target set\|tip`, `/milestone attest-containment`, `/milestone resolve-disarm`, `/milestone candidate record\|verify\|sign-off`, etc.) and updates `tui/parity.rs`. Untrusted text scrubbed via `ants_proto::text`. | Mapped in `crates/ants-operator/src/tui/parity.rs` (`CLI` in `.12`, `MCP` in `.13`); parity test green with 0 `Missing` rows; keymaps in `tui/keymap.rs`. |
| **CLI (`.12`) (`crates/ants-operator/src/cmd/milestone.rs`, `task.rs`)** | `ants milestone` subcommands (`create`, `list`, `show`, `invite`, `accept`, `decline`, `leave`, `target set`, `target tip`, `scope-add`, `blocker`, `attest-containment`, `remove [--preview] [--preview-digest <D>] [--request-exclusion]`, `resolve-disarm --task <T> --pr <URL> (--observed-head <SHA> \| --accept-risk) --reason <WHY>`, `resolve-late-merge`, `activate`, `focus`, `policy`, `freeze`, `exception`, `candidate record`, `candidate verify`, `candidate sign-off`, `carryover`, `complete`) with `--release-version` per board (`ants --version` unchanged at `cli.rs:38`). `ants milestone show` & `remove --preview` render board targets, 3-part evidence apart, non-exclusion note, observed arm vs disarm status (`pending`/`reopened`/`observed disarmed`/`accepted risk`), pre-PR tracked tasks, and late/post-`Complete` exposure. On `RemovalPreviewInvalidated`, interactive `remove` shows changed categories, re-fetches preview, and re-prompts; `--json`/non-interactive exits non-zero with structured delta. `ants task create/update --milestone`, `ants task close --duplicate-of`, `ants task why` showing `ProjectedNotReady` + `FocusHold`. All support `--json`. | Every long flag documented in `README.md` / `docs/` (`crates/ants-operator/src/cli.rs:573` test); every subcommand mapped in `tui/parity.rs` in `.12`. |
| **MCP tools (`.13`) (`crates/ants-daemon/src/mcp/`)** | New `milestone` tool (read actions: `list`, `show`, `removal_preview`; authorized lead write actions matching `§3.2`, explicitly including `set_target`, `record_branch_tip`, `attest_containment`, `resolve_disarm` with `kind: "observed_disarmed" \| "accepted_risk"`, `candidate_record`, `candidate_verify`, `candidate_sign_off`, and `resolve_late_merge`) + `task` tool additions (`why` includes `FocusHold`, `close` adds `duplicate_of` + `removal_preview_digest` + `request_exclusion`, `create`/`update` add `milestone`). `show` and `removal_preview` return full targets, 3-part evidence, disarm states, pre-PR watches, and late/post-`Complete` exposure; `remove` returns structured `RemovalPreviewInvalidated` prompting re-preview. Preserves `WriterTrust` untrusted-thread refusal (`crates/ants-daemon/src/mcp/tasks.rs:41`) and trail-gate rules. | Mapped to `/milestone` in `tui/parity.rs` `MCP` table in `.13`; documented in `docs/architecture/mcp-tools.md`. |
| **Web client (`ants-web`, `web-3g7`, `ants-6lu`)** | Read-only parity with `ants chat` (`docs/spec/clients.md:74-77, 141-143`) via `ants-client` wasm32 bindings (`ReadOutcome<T>`) over `ants.taskread.<human>.web` (`_INBOX.<human>.taskread.web`, correlated by `request_id`): milestone list (`MilestoneListSnapshot`), detail (`MilestoneSnapshot`, complete or paged rows), per-board/aggregate readiness, original commitment breakdown, holds, blockers, pending reviews, dependencies, board targets, removal history (`removal_records` with evidence at apply) beside live exposure, 3-part evidence apart with non-exclusion note, observed arm vs disarm resolution (`pending`/`reopened`/`observed disarmed`/`accepted risk`), pre-PR tracked tasks, late/post-`Complete` exposure, no redaction (no board is restricted in v1, §5.2). Adds grant-derived `Capabilities::taskread` beside `Capabilities::tasks_read`, which stays (hiding the milestone views + offering renewal when `taskread` is absent, including v4). Board, task and queue views keep their raw reads, and `Client::pull_threads(&PullLink)` keeps resolving PR threads locally, unchanged (§5.3). No write actions. | Verified against shared `crates/ants-proto/tests/fixtures/milestones/` Fixtures 1–3, 5–7 + 2b/2c (`web-l2j`, `ants-6lu`, `web-3g7`, `ants-nu3.16`). |
| **Admin orders** | None: milestones, board targets, containment attestations, and disarm resolutions belong to boards and tasks under board/team/human rights via the keeper and act on no machine (`docs/spec/tasks.md:557`). | — |
| **`ants doctor`** | Nothing new for planning choices or release-watch state (`docs/spec/tasks.md:558-559`): pending/reopened disarms, pre-PR watches, and late-merge warnings appear in milestone views, not as machine faults; existing task-log/keeper/forge health checks cover `TASKS_BUCKET` and `FORGE_STATE_BUCKET`. | — |
| **Docs & `contrib/skills/` (`.12`, `.13`, `.15`)** | Update `docs/tasks.md`, `docs/cli.md`, `README.md`, `docs/architecture/mcp-tools.md` (rules, board targets, 3-part evidence & non-exclusion semantics, preview invalidation & refresh, disarm observation vs accepted risk & reopen, pre-PR/late-link/post-`Complete` watches, dispatch decision table, rollout, three-board example, all new CLI flags). Update `contrib/skills/ants-tasks/SKILL.md` so lead ants know how to set targets, attest containment, re-preview on invalidation, resolve disarms without claiming exclusion, and act on late/post-`Complete` warnings. | `readme_or_docs_name_every_long_flag` (`cli.rs:573`) green; verified in `.12`, `.13`, `.15`. |

---

## 11. Crate-by-Crate Changes, Test Seams, and Rollout

| Crate | Modules added / changed | Key test seams |
|---|---|---|
| `ants-proto` | `tasks/milestone.rs` (`BoardTarget`, `ResolvedBranchTip`, `EvidenceTarget`, `EvidenceSlot<T>`, `LandedEvidence`, `ContainedEvidence`, `VerifiedCandidateEvidence`, `ObservableArmState`, `PreviewInvalidationReason`, `DisarmTrigger`, `DisarmObservation`, `DisarmAcceptedRisk`, `KnownArmBaseline`, `DisarmResolution`, `DisarmStatus`, `OutstandingDisarm`, `WatchOrigin`, `WatchedPrState`, `WatchedPr`, `PendingRemovalWatch`, `LateMergeObserved`, `LateMergeAction`, `LateMergeResolution`, `RemovalKind`, `ScopeApproval`, `CandidateDecision`, `RemovalRecord`, `RemovalExposure`, `LateMergeWarning`), `tasks/read.rs` (`TaskReadRequest`/`Reply`/`Route`/`Outcome`/`Denial`, `ListMilestonesQuery`, `ShowMilestoneQuery`, `MilestoneListSnapshot`, `ReadScope`, `ProjectedNotReady`), `tasks/event.rs` (`duplicate_of`, `request_exclusion`, `DuplicateDepReplaced`, `focus_seq`), `tasks/request.rs` (`dispatch_rank`, `focus_seq`, `due_order`, `MilestoneApplied { outstanding_disarms }`/`FocusApplied`), `tasks.rs` (`Task.pending_removal_watches`), `subject.rs` (`taskread*`, `_PERSON.*.taskread`), `permissions/{mod,user,human,web,services,assistant}.rs` (joins unreleased `PERMISSIONS_VERSION = 5`, see `§12` item 1; `web.rs` test excepts `taskread_web` beside `hub_version`) | Round-trip serialization, `DispatchRank` snake_case JSON, canonical JSON Fixtures 1–3, 5–7, 2b, 2c in `tests/fixtures/milestones/` (`.4`); pure state-machine & rights tables including `SetBoardTarget`/`RecordBranchTip`/`AttestContainment`/`ResolveDisarm` (`.5`); duplicate-close graph/scope/authority/cycle/Case-3 tests (`.8.2`); NATS ACL isolation tests (`.6`); policy, review-freeze, & tie-order tables (`.7`). |
| `ants-client` | `device.rs` (`Capabilities::taskread` beside `tasks_read`, `Session.web`), `error.rs` (`ErrorKind::CapabilityMissing`), `client/milestones.rs` (`ReadOutcome<T>`, `taskread` RPC methods with subscribe-before-publish `request_id` correlation), `milestones.rs` (shared progress/readiness/target/3-part-evidence/disarm/exposure helpers, `wasm32`-clean) | Fixture parity tests, `wasm32-unknown-unknown` build, v4 vs v5 capability derivation (no version gate / no raw fallback), concurrent same-user web correlation, definitive denial vs transient error clearing, real keeper round trips + restart reprojection checks (`.10`). |
| `ants-daemon` | `tasks/view.rs` (`_m.id.*`, `_m.focus`, `board_policy_seq`, `last_unheld`, `removed_exposures`, symmetric-diff + board-wide `touched_with_milestones`, `StoredOutcome`), `tasks/keeper.rs` (`reconcile_pending` incl. `PendingRemovalWatch`, `answer_read`, `AttemptStarted` + `Stalled` policy validation, `MILESTONE_DISPATCH_ENABLED` gate), `tasks/keeper/forge/evidence.rs` (`RemovalEvidenceProvider`, `ForgePull::readiness()`, canonical `preview_digest`) & watch reconciler in `forge/waits.rs` (`.8.1`), `tasks/queue.rs` (`.9.1`), `tasks/dispatch.rs` & `dispatch/follow.rs` (`.9`), `mcp/tasks.rs` & `mcp/milestones.rs` (`.13`) | Real JetStream storage tests: concurrent activation/leave/focus CAS, crash-before-reconcile & retry-after-partial-reconciliation recovery (`.8`); `RemovalRecord` frozen at apply and folded identically after restart (`.8`); 9-scenario `.8.1` isolation matrix (`§6.4`: same ref across repos, moved tip vs pinned SHA, squash/revert/cherry-pick, `WebRestricted` redaction, preview invalidation vs advisory ticks, Anthub cancel racing landing + re-arm/head-change reopen + non-spinning `AcceptedRisk`, authority denial & uncertain `ForgePull::readiness()` state, crash/restart replay, pre-PR task + pre/post-`Complete` links + closed PR + post-`Complete` `LateMergeWarning`); incremental vs `queue::rebuild` equivalence (including freeze with backlog + reviews, diamond edge removal, missed-delete unhold `since` reset, held-task zero-stall tests) (`.9.1`); stale-queue race vs `AttemptStarted` and `Stalled` + `scripts/check.sh --footprint` (`.9`); MCP schema/auth/untrusted tests (`.13`). |
| `ants` (CLI & TUI) | `cmd/milestone.rs`, `cmd/task.rs`, `cli.rs`, `tui/work.rs`, `tui/milestone.rs`, `tui/command/slash.rs`, `tui/parity.rs` | TUI navigation/reconnect/redaction/removal-watch/terminal-safe rendering (`.11`), CLI flag parsing (`--release-version` vs `--version`, `target set/tip`, `attest-containment`, `resolve-disarm`), interactive preview-invalidation refresh UX, `readme_or_docs_name_every_long_flag` (`cli.rs:573`), `tui/parity.rs` (`.12`), throwaway-colony E2E topology (`.14`). |

---

## 12. Downstream Task Boundary Flags (for `ants-nu3.3` Reconciliation)

1. **`ants-nu3.4` (`ganondorf-wire`) — single owner of milestone `PERMISSIONS_VERSION` changes (joining unreleased v5):**
   - **Batching rule & `ants-iun` cutover flag for `ants-nu3.3` / `ants-6lu` / Riju before `.4` begins:** On `origin/main` `8095ec97`, `PERMISSIONS_VERSION` is `5` (`crates/ants-proto/src/permissions.rs:110`, bumped in `ants-iun` `e9eb66d7`), while the latest released tag `v0.16.0` still carries `4`. Because `5` is unreleased, per quang's 2026-12-15 batching rule (one permissions cutover per unreleased batch), `.4` joins unreleased **`PERMISSIONS_VERSION = 5`** (`--before 5`, `min_permissions_version: 5`) with **no further bump** — bumping to `6` ONLY if a release tag carrying `5` ships before `.4` lands. Because `ants-iun` added read-only direct gets on `TASKS_BUCKET`, `BOARDS_BUCKET`, `TASK_QUEUE_BUCKET`, `TRAIL_RUNS_BUCKET`, `STREAM.INFO.KV_ants_tasks`, and `ants.kv.<bucket>.>` republish to `Permissions::for_web` (`crates/ants-proto/src/permissions/web.rs:81-86, 106`; `docs/spec/clients.md:130-132`), and their retirement was planned only to keep a restricted board off the bus, v5 `for_web` keeps all of them (`ants-7mc`, quang 2026-12-16: no board visibility in v1); `docs/spec/clients.md:130-132` stands, and the keeper serves the web only milestones, removal previews and `why`.
   - `.4` owns all reconciled `§6`–`§7` wire types (`BoardTarget`, `ResolvedBranchTip`, `EvidenceTarget`, `EvidenceSlot<T>`, `LandedEvidence`, `ContainedEvidence`, `VerifiedCandidateEvidence`, `ObservableArmState`, `PreviewInvalidationReason`, `DisarmTrigger`, `DisarmObservation`, `DisarmAcceptedRisk`, `KnownArmBaseline`, `DisarmResolution`, `DisarmStatus`, `OutstandingDisarm`, `WatchOrigin`, `WatchedPrState`, `WatchedPr`, `PendingRemovalWatch`, `LateMergeObserved`, `LateMergeAction`, `LateMergeResolution`, `RemovalKind`, `ScopeApproval`, `CandidateDecision`, `RemovalRecord`, `RemovalExposure`, `LateMergeWarning`), `DispatchRank` (snake_case JSON + `as_u8()`), `TaskOutcome::{MilestoneApplied { outstanding_disarms }, FocusApplied}`, `TaskRefusal::{RemovalPreviewInvalidated, DisarmHeadMismatch, DisarmContradictsForge, PullAlreadyClosed, PullAlreadyLanded}`, `TaskChange::Closed.{duplicate_of, removal_preview_digest, request_exclusion, ...}`, `TaskChange::DuplicateDepReplaced`, `TaskDue.{dispatch_rank, focus_seq}`, `TaskChange::{AttemptStarted, Stalled}.focus_seq`, `Task.{graph_seq, pending_removal_watches}`, `TaskReadRequest`/`TaskReadReply`/`TaskReadRoute`/`TaskReadOutcome`/`TaskReadDenial` (with echoed `request_id`, `ListMilestonesQuery`, `MilestoneListSnapshot`, `ShowMilestoneQuery` paging/pending reviews/dependencies/removal history, and `ProjectedNotReady`), credential-isolated reply subjects (`_PERSON.<human>.taskread` vs `_INBOX.<human>.taskread.web` vs `_INBOX.<ant>.taskread`), and canonical JSON Fixtures 1–3, 5–7, 2b, 2c in `crates/ants-proto/tests/fixtures/milestones/`.
2. **`ants-nu3.5` (`ganondorf-tasks`) & `ants-nu3.8.2` (`ganondorf-tasks`):** `.5` owns core milestone participation,
   focus, lifecycle, board targets (`SetBoardTarget`, `RecordBranchTip`), containment attestations (`AttestContainment`),
   candidate verification (`VerifyCandidate` separated from containment), disarm resolution (`ResolveDisarm`), and
   `RemovalExposure` creation for every removed task (including 0-PR tasks); **`.8.2` owns duplicate-close rules**
   (consuming `.4` types and `.5` scope transitions, including intended wait-graph cycle preflight BEFORE coalescing,
   `D.parents()` coverage, `MAX_TASK_DEPS = 64`, blocker-mark transfer, and Case-3 removal preview/exclusion/exposure
   integration for `.8`).
3. **`ants-nu3.6` (`ganondorf-auth`):** NATS ACL tests verifying reply isolation (`_PERSON` vs `_INBOX`) and v5
   `for_web`: it keeps the raw task reads `ants-iun` gave it and adds `ants.taskread.<human>.web` (v6 only if a tag
   carrying 5 ships before `.4`). No redaction, visibility or cutover tests: none of them is in v1 (§5.2, §5.3,
   `ants-7mc`). `ants-nu3`'s criterion 3, testing restricted tasks, waits until board visibility exists; v1 gets no
   stand-in viewer (quang, 2026-12-16, ants-7mc).
4. **`ants-nu3.8` (`ganondorf-tasks`) & `ants-nu3.8.1` (`ganondorf-upgrades`):** `.8` owns single-stream `TASKS_BUCKET`
   persistence, `completed_seq`, `reconcile_pending()` barrier (covering `AutoFocus`, `ClearFocus`, `CarryIn`,
   pre-allotted `CreateFollowUps`, preflighted `DuplicateResolve`, and `PendingRemovalWatch`), `StoredOutcome`
   replay, board readiness & candidate invalidation, `answer_read()`, and `MILESTONE_DISPATCH_ENABLED = false`. `.8.1`
   owns `keeper/forge/evidence.rs` (`RemovalEvidenceProvider`, consuming shipped `ForgePull::readiness()` from `ae459d1c`,
   3-part evidence evaluation, canonical `preview_digest` binding all material fields vs advisory ticks) + phase-independent
   `WatchedPr` reconciliation (closed, re-arm/head-change reopen, late merge before & after `Complete`) in
   `keeper/forge/waits.rs` and `Keeper::repair()` behind the two seams of `§6.4` (`RemovalEvidenceProvider`, `Keeper::reconcile_watches` as built), proven by the 9-scenario
   isolation test matrix (`§6.4`).
5. **`ants-nu3.9.1` (`ganondorf-tasks`) & `ants-nu3.9` (`ganondorf-daemon`):** `.9.1` implements board-wide invalidation
   on phase/focus/policy changes, strictly monotonic batch-independent/restart-identical `board_policy_seq(B)` using
   `Milestone::board_last_seq` (tested across 1-batch vs 2-batch catch-up, departed-membership `80 -> 90 -> 100`
   round-trip with old stall rejected and two repairs preserving the fresh `since`, and cold restart), missed-delete
   unhold `since` reset, and held-task zero-stall tests. `.9` implements `dispatch::next`, `leads/follow.rs` populating
   `Stalled.focus_seq` on non-live stalls, `QueueStale` / `MilestoneHeld` validation for BOTH `AttemptStarted` and
   `Stalled`, and flips `MILESTONE_DISPATCH_ENABLED = true`.
6. **Surface sequencing (`.11` → `.12` → `.13`):** `.11` lands `ants chat` Work views (including board targets, Removal
   Watch & Forge Actions panel, 3-part removal preview + invalidation refresh, and candidate record/verify/sign-off);
   `.12` lands CLI + `/milestone` slash commands (`target set|tip`, `attest-containment`, `resolve-disarm`, etc.) +
   `tui/parity.rs` CLI parity; `.13` lands MCP `milestone` + `task` additions + `tui/parity.rs` MCP parity.
7. **Spec confirmation requested from Riju during PR review (carried from `#197`):** `docs/spec/tasks.md:109, 205` states
   a board with no active milestone keeps today's order unchanged, while `150-152, 173-174` states a frozen milestone's
   freeze binds its scoped tasks on every board, focused on it or not. This design enforces a frozen milestone's freeze
   on its own scoped tasks even when their home board has no active focus (leaving all other tasks on that board
   untouched).
8. **Consumer tasks (`hub-m77`, `web-l2j`, `ants-6lu`, `web-3g7`):**
   - **`hub-m77` (Anthub) & `ants-ww8` (`v0.17.0`):** Zero Anthub code changes block `ants-nu3` v1 or `v0.17.0`. Obsolete `ForgePull.auto_merge` /
     `ForgeChange::Disarmed` proposals are removed because `ants-du1` (`ae459d1c`) already shipped `ForgePull.merge_readiness`
     and `ForgePull::readiness()`. Only optional additive `ForgePull.base_branch: Option<String>` (and external post-v1
     conditional cancel) remain — strictly out of v1 prerequisites (`§6.5`).
   - **`web-l2j` / `ants-6lu` / `web-3g7` (Ants Web):** `ants-6lu` resolves Web gaps G1–G6 against `f5f4a411`,
     `8318695e`, `ants-web 74e7ebab`, and `ants-nu3.3.3` (`39385bde`): keeping `Client::pull_threads(&PullLink)` local
     and unchanged, grant-derived `Capabilities::taskread` beside `tasks_read`, typed `ReadOutcome<T>`, complete/paged
     `MilestoneSnapshot` rows/pending reviews/dependencies/rank eligibility, persisted removal history + exposure +
     post-completion detail (`RemovalRecord`, Fixture 7), `MilestoneListSnapshot`, and echoed `request_id` correlation.
     Web re-reviews Fixtures 1–3, 5–7, 2b, 2c before `.4`. v5 takes no raw read from the web (§5.3), so there is no web
     cutover or migration: no pre-cutover `ants-web` PR, and `web-3g7` adds the milestone views on the `ants-client`
     tag carrying `.10`, verifying the v5 grants live before hub deployment.
