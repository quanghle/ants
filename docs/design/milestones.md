# Design: Milestones — Storage, Scheduling, Visibility, and Shared Client Contract

Design for [docs/spec/tasks.md](../spec/tasks.md#milestones) (`ants-nu3.1`, landed at `8318695e`) and
[docs/spec/clients.md](../spec/clients.md#a-feature-lands-with-its-surfaces) (`ants-nu3`, task `ants-nu3.2`; baseline
`origin/main` at `8318695e49b19c6230e6db515f89415061cab135`). Serves consumer reviews `hub-m77` (Anthub board use) and
`web-l2j` (Ants Web use), reconciliation `ants-nu3.3`, and implementation tasks `ants-nu3.4` through `ants-nu3.16`
(including `ants-nu3.8.1`, `ants-nu3.8.2`, `ants-nu3.9.1`) and `web-3g7`.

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
| 5 | `FORGE_STATE_BUCKET` is keeper-only; `ForgePull` lacks `base_branch` and `auto_merge` | `crates/ants-proto/src/permissions/services.rs:255-292`, `forge.rs:413-438`, `forge/event.rs:152-156` | Release-inclusion evidence must evaluate inside the keeper from task logs/links, candidate attestations, and optional bus-forge state — never calling Anthub or inspecting git — and reconcile merges observed after removal apply. |

This design enforces nine invariants:

1. **Single-stream atomic fence (`TASKS_BUCKET`).** Milestone records (`_m.id.<id>`) and board focus/policy records
   (`_m.focus`) are stored in `TASKS_BUCKET` (`KV_ants_tasks`). Every task mutation, `AttemptStarted`, `Stalled`, focus
   switch, freeze, and scope change shares one JetStream stream sequence (`view.upto`) and one CAS fence. Zero new KV
   buckets are added.
2. **Credential-isolated keeper read boundary (`ants.taskread.*`).** Every client (CLI, `ants chat`, MCP tools, Ants
   Web) reads milestones, readiness, focus-aware `why`, removal previews, and web PR-thread lookups through a read-only
   keeper RPC whose reply subjects isolate human CLI (`_PERSON.<human>.taskread`), web (`_INBOX.<human>.taskread.web`),
   and ant (`_INBOX.<ant>.taskread`) traffic. All redaction happens *before* serialization.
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
   resets it. Every consent, focus, scope, exception, candidate, removal, late-merge observation, and carryover
   transition is appended to the non-expiring log with actor, server timestamp, reason, approval, and decision metadata.
9. **Safe staged rollout.** Activation remains unavailable (`TaskRefusal::NotYetEnabled`) through `ants-nu3.8` and
   `ants-nu3.9.1`, and is enabled only in `ants-nu3.9` once both queue recovery and authoritative `AttemptStarted` /
   `Stalled` validation have landed. Unfocused boards keep 100% identical behavior.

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
| `_m.id.<milestone_id>` | `MilestoneRecord { event: MilestoneEvent, milestone: Milestone }` | 1 key per milestone | All messages on key (append-only, no expiry) |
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

Most milestone operations mutate a single key (`_m.id.<id>` or `_m.focus`) in one `TASKS_BUCKET` CAS append. Five
operations span multiple keys, and EVERY one declares an explicit durable `PendingOp` on its primary record:

| Operation | Primary append (atomic CAS on `view.upto`) | Durable `PendingOp` & idempotent `reconcile_pending` step | Crash-safety guarantee |
|---|---|---|---|
| **Activate shared milestone** | `_m.id.<M>`: `phase = Active`, `original_commitment` frozen, `pending: Some(PendingOp::AutoFocus { boards })` | Appends `_m.focus` setting `active_focus = Some(M)` ONLY for boards in `boards` whose current `active_focus.is_none()` (never displacing another focus!), then appends `_m.id.<M>` clearing `pending`. | Crash after primary append finishes `_m.focus` on restart before any next request or queue sync. |
| **Board `Leave` or Milestone `Complete` focus clearing** | `_m.id.<M>`: sets board `Left` (or milestone `Complete`), removes board's scoped tasks if `Leave`, sets `pending: Some(PendingOp::ClearFocus { boards })` (`[board]` for `Leave`, all `Accepted` boards for `Complete`) | Appends `_m.focus` clearing `active_focus -> None` ONLY for boards in `boards` whose `active_focus == Some(M)`, then clears `pending` on `_m.id.<M>`. | A departed board or completed milestone can never remain stranded as `active_focus` after a crash. |
| **Carry over (`M1 -> M2`)** | `_m.id.<M1>`: moves `tasks` from `scope` to `carried_over` (`to = Some(M2)`), sets `pending: Some(PendingOp::CarryOverIn { to: M2, tasks, origin_seq })` | Appends `MilestoneEvent::CarriedOverIn { from: M1, origin_seq, tasks }` to `_m.id.<M2>` (idempotent by `(M1, origin_seq)` recorded in `M2.applied_origins`), then clears `pending` on `_m.id.<M1>`. | No task can appear in both `M1` and `M2`, nor disappear between them. |
| **Remove with `CreateRevert` / `CreateDisable`** | `_m.id.<M>`: pre-allots every follow-up `TaskId` against `view` **before commit** (`!view.holds(&id)`, distinct in batch), embeds `FollowUpSpec { reserved_id, origin_token, draft }` in `pending: Some(PendingOp::CreateFollowUpTasks { specs, origin_seq, created: [] })` | For each `spec`: checks if `view.set.get(&spec.reserved_id)` already exists AND carries `Link::External { system: "ants-milestone-followup", id: spec.origin_token }`. If not, appends `TaskChange::Created` under `spec.reserved_id` (with `origin_token` link). Because `reconcile_pending` runs before any other `TaskOp::Create`, no unrelated task can claim `reserved_id`. Records `created_tasks` on `_m.id.<M>` and clears `pending`. | Zero ID collision with unrelated work; replay or crash mid-batch creates each follow-up task exactly once. |
| **Close task `D` as duplicate of `O`** (`ants-nu3.8.2` + `.8`) | `<D.key()>`: `TaskChange::Closed { resolution: Done, duplicate_of: Some(O), .. }` **only after a two-stage in-memory preflight dry-run**: **(1) Intended wait-graph cycle check BEFORE coalescing:** every explicit `Blocks(D)` dependent `X` requires `X waits_for O` and every open parent `P ∈ D.parents()` (both dotted `D.id.parent()` AND explicit `DepKind::ParentChild`, matching `tasks.rs:1004-1012`) requires `P waits_for O` (unless `P == O` or `P ∈ O.parents()`). Because `ParentChild` points opposite to `Blocks` (`tasks.rs:369-373`), if `X` already has `ParentChild(O)` or `O` is an ancestor of `X`, `O` waits for `X` while `X` must wait for `O` → **refuse immediately as `TaskRefusal::Cycle`** (never coalesce `Blocks(O)` into `ParentChild(O)`!). **(2) Coalescing & schema dry-run:** coalesce only same-direction `Blocks(O)`, upgrade existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)` (`tasks.rs:1283-1296`), verify `deps.len() <= MAX_TASK_DEPS (64)` via `Task::check()` on every target `X` and `P`, and validate milestone transfer/freeze/approval/preview. Unrepresentable transfers are refused **before** appending `Closed`. Stores durable `Task::pending_duplicate: Option<PendingDuplicate { original: O, close_seq, explicit_dependents, parent_blocks_targets, milestone_transfer }>` | 1. For each `X` in `explicit_dependents`: applies `TaskChange::DuplicateDepReplaced { from: D, to: O }` which removes `Blocks(D)` and coalesces same-direction `Blocks(O)` (skips if `X == O` or `X` already has `DepKind::Blocks` on `O`; upgrades existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)`; else inserts `Blocks(O)` — never skips for `ParentChild(O)`, which preflight already refused as a cycle!). 2. For each `P` in `parent_blocks_targets` (`D.parents()`, covering both dotted and explicit `ParentChild` parents): skips if `P == O`, `P ∈ O.parents()`, or `P` already has `Blocks(O)`; upgrades existing `Related`/`DiscoveredFrom(O)` in place to `Blocks(O)`; else appends `Blocks(O)`. 3. Applies `milestone_transfer` on `_m.id.<M>` (idempotent by `(D, close_seq)` in `M.applied_origins`). 4. Clears `pending_duplicate` on `<D.key()>`. | Preflight prevents any cycle or unrepresentable follow-up from ever entering `reconcile_pending`; crash after the 1st write resumes deterministically before any next request. As defense-in-depth against corrupted records, an unexpected single-item failure quarantines that `PendingOp` and logs for repair rather than blocking unrelated keeper operations. |

**Reconciliation Barrier & Retry-After-Partial-Reconciliation Rule:**
1. Every keeper entry point — `Keeper::answer` (`taskadm`), `Keeper::answer_read` (`taskread`), `Keeper::repair`, and
   `Keeper::sign` — runs `catch_up(&mut view)` followed immediately by `reconcile_pending(&mut view)` **before**
   checking `view.stored(&request.id, &request.by)`, running `decide()`, projecting reads, or calling `queue::sync`.
2. A client receives `TaskOutcome::*Applied` **only after** both the primary append and all of its `reconcile_pending`
   writes are durably stored in `TASKS_BUCKET`.
3. **Retry after partial reconciliation:** If Keeper 1 appends `_m.id.<M>` (carrying `request = R` and `pending = Some(...)`),
   creates 1 of 2 follow-up tasks, and crashes before replying, the client repeats request `R` (same `request.id`) to
   Keeper 2:
   - Keeper 2 calls `catch_up(&mut view)` → sees `pending` on `_m.id.<M>`.
   - Keeper 2 runs `reconcile_pending(&mut view)` **first**, creating follow-up task 2, appending the completion record
     (carrying `request: Some(R.id)` and `created_tasks: [t1, t2]`, `outstanding_actions: [...]`) that clears `pending`,
     and updating `view.requests[R]` to the final `StoredOutcome`.
   - Keeper 2 then hits `view.stored(&R.id, &R.by)` and returns the exact `TaskOutcome::MilestoneApplied { milestone: M,
     last, created_tasks: [t1, t2], outstanding_actions }`.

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
  - Under `FeatureFreeze` and `ReleaseCandidate`, new starts narrow to: (a) scoped `TaskKind::Bug` tasks of the
    milestone, (b) **all reviews of the milestone's scoped tasks** (ordinary tasks, bugs, epics, decisions), (c) P0 work
    and reviews of P0 work, (d) tasks named in `exceptions` and their reviews, and (e) reviews of attempts started
    before the freeze (`attempt.fence < frozen_seq`). Live attempts and fired waits always continue
    (`docs/spec/tasks.md:170-174, 199`).
- **Release Candidates (`CandidateRecord` per board):**
  - Only boards with `release_version: Some(_)` record candidates (`version`, 40-hex `commit`, optional
    `attestation: CandidateAttestation { included_commits, included_prs, note }`).
  - Recording the first candidate on any release board while in `FeatureFreeze` transitions the milestone phase to
    `ReleaseCandidate` (freeze rules remain in effect).
  - Recording a new candidate immediately clears prior `verified` and `signed_off` on that board (`docs/spec/tasks.md:177-178`).
  - Recording any scope removal, carryover, scope addition, or post-apply late-merge observation on a board **after**
    its current candidate was recorded sets `candidate.invalidated = Some(CandidateInvalidation { at, by, reason, event_seq })`,
    marking that board (and the milestone) **not ready** until a rebuilt candidate is recorded, verified, and signed off.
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
  4. On completion, `PendingOp::ClearFocus { boards }` clears `active_focus` on every board focused on the completed
     milestone (`active_focus -> None`). Live attempts continue untouched.
- **Close as duplicate (`TaskChange::Closed { duplicate_of: Some(original) }`, owned by `ants-nu3.8.2` + `.8`):**
  - Refused if `original == task`, if `original` is itself closed as a duplicate (follow chain or refuse direct loop/self
    per `ants-nu3.8.2` acceptance: resolve duplicate chain to canonical live/non-duplicate target or refuse cycle), if
    `task` has open children (must resolve children first since dotted children cannot be re-parented), or if moving
    `task`'s explicit `Blocks` dependents AND adding `Blocks(original)` to `task`'s open dotted/`ParentChild` parent
    would close a dependency cycle (cycle path redacted for unreadable boards).
  - Milestone transfer rules (`docs/spec/tasks.md:266-275`):
    - If `task` is in milestone `M`:
      - **Case 1:** `original` is in **no milestone** and its board is `Accepted` in `M` → `original` joins `M` in
        `task`'s place (inheriting `is_blocker` if `task` was a blocker). Requires actor to manage `original`'s board
        (else refused).
      - **Case 2:** `original` is **already in `M`** → counted once; if `task` was a blocker, `original` gains
        `is_blocker` (requires actor to manage `original`'s board, else refused).
      - **Case 3:** `original` is in **another milestone** or on a **non-participating board** → `original` stays where
        it is; `task` leaves `M` via the **removal rules**, requiring `removal_preview_digest`, post-freeze `approval`,
        and pinned-candidate `candidate_decision` when applicable (removing its blocker mark under that same approval).

### 3.2 Keeper Authorization Matrix (`MilestoneRights`)

Checked exclusively inside the keeper from the authenticated NATS request subject (`Requester::Human`,
`Requester::Ant`, `Requester::Webhook`), `BOARDS_BUCKET`, and `TEAMS_BUCKET` (`TeamDirectory`):

- `manages_board(by, board)` = `by.is_human() || directory.manages(ant, &board.team)` (`tasks/rights.rs:49-55`).
- `is_milestone_owner(by, milestone)` = `manages_board(by, &milestone.owner_board)`.

| Operation | Required authority | Webhook / Web device / Non-lead ant |
|---|---|---|
| Create milestone on `owner_board` | `manages_board(by, owner_board)` | Refused (`NotAllowed`, naming rule) |
| Edit milestone metadata / invite board | `is_milestone_owner(by, M)` | Refused |
| Accept / Decline / Leave / set local owner / set `--release-version` / set target branch for board `B` | `manages_board(by, B)` | Refused |
| Scope add / remove / mark blocker / carryover / exception / candidate record, verify, sign-off for tasks on board `B` | `manages_board(by, B)` (and `B` must be `Accepted` in `M`) | Refused (an ant never scopes its own tasks; another board's lead never scopes `B`'s tasks) |
| Set board `B` focus, spillover, or backlog policy | `manages_board(by, B)` | Refused |
| Activate / Freeze / Complete milestone `M` | `is_milestone_owner(by, M)` | Refused |
| Read milestones / snapshots / removal preview / `why` / `pull_threads` | Any authenticated `ant`, `human`, or `web` on `ants.taskread.*`, filtered by `ReadScope` | Allowed read-only (redacted per `ReadScope`); webhooks have no `taskread` right |

Every refusal names the exact rule violated and NEVER reveals details of unreadable boards or tasks.

---

## 4. Scheduling Policy, Transitive Queue Sync, and Concurrency Fence

### 4.1 Shared Pure Policy (`ants-proto::tasks::milestone::policy`)

All three consumers — keeper (`queue::due` & `decide`), daemon (`dispatch::next`), and clients (`ants-client` `why`
rendering) — call the exact same pure I/O-free function in `ants-proto`:

```rust
/// Dispatch rank for ready non-live tasks (lower sorts earlier in `due_order`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
    /// Eligible task in another milestone while spillover is on (active focus only).
    Spillover = 4,
    /// Eligible task in no milestone while backlog is on (active focus only).
    Backlog = 5,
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
2. **Non-review P0 (`T.priority == 0`):** Always `Eligible { rank: P0 }`.
3. **Own milestone freeze check (`M_t = Some(M)` where `M.phase` is `FeatureFreeze | ReleaseCandidate`):**
   - Binds `T` on **every board, focused on `M` or not** (`docs/spec/tasks.md:173-174`).
   - If `T.kind != TaskKind::Bug && !M.exceptions.contains_key(&T.id)`: return `Held(Frozen { milestone: M })`.
4. **No active focus on `B` (`F == None`):**
   - Return `Eligible { rank: Unfocused }`. (For any board with no active focus and no frozen-milestone task, every P0
     has `rank = 0` and every P1–P4 has `rank = 3`, preserving exact existing `(priority, created_at, id)` order.)
5. **Active focus `F = Some(M_f)` on `B`:**
   - **If `M_f.phase` is `FeatureFreeze | ReleaseCandidate`:**
     - If `M_t == Some(M_f)` (already passed bug/exception check in step 3):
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

---

## 5. Visibility, Read Boundary, and Permissions (`PERMISSIONS_VERSION` 4 → 5)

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
  `ants.taskread.*.web`, `publish` on `_INBOX.*.taskread`, `_INBOX.*.taskread.web`, `_PERSON.*.taskread`, and
  read-only `$JS.API.DIRECT.GET.KV_ants_colony_settings` (to verify the durable v5 web cutover stamp).

### 5.2 Board Visibility Policy (v1 Scoped to Enforceable Web Restriction) and `RedactingProjector`

Add an optional visibility field to `Board` (`crates/ants-proto/src/tasks.rs:1070`), scoped strictly in v1 to what raw
NATS ACLs cryptographically enforce:

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardVisibility {
    /// Default (`docs/spec/tasks.md:156`): readable by every colony member and web device.
    #[default]
    Colony,
    /// Readable by colony ants and CLI humans; restricted from web devices (projected counts &
    /// redacted stubs only over `ants.taskread.<human>.web`, and zero raw bucket reads in NATS).
    /// Per-team / per-human exclusions are explicitly deferred until scoped non-web credentials
    /// drop stream-wide `$JS.API.DIRECT.GET.KV_ants_tasks`.
    WebRestricted,
}
```

On every `TaskReadRequest` and `TaskRefusal::Cycle`, the keeper derives `ReadScope` strictly from the authenticated NATS
subject (`ant` vs `person` vs `web`) + `BOARDS_BUCKET` — never trusting any client-supplied scope. Every colony ant and
CLI human reads all boards (`docs/spec/tasks.md:156`); a web credential (`subject` ending in `.web`) cannot read any
`BoardVisibility::WebRestricted` board either via raw NATS buckets or via `taskread`.

**Redaction enforced BEFORE JSON serialization across EVERY response type:**

| Surface / Field | Readable board | Unreadable board (`!scope.can_read(board)`) |
|---|---|---|
| Per-board & aggregate counts | Exact counts | Exact counts (readiness adds up across all boards) |
| Task rows in `MilestoneSnapshot` | Full `MilestoneTaskView` | **Omitted**; only `redacted_counts: BTreeMap<TaskState, u32>` |
| Cross-board blockers (`MilestoneTaskView.waiting_on_prereqs`) | `BlockerRef::Visible { task, board, state, title }` | `BlockerRef::Restricted { board, state }` — zero ID, title, body, assignee, or link |
| `TaskWhySnapshot.ready_reasons` (`ProjectedNotReady`) | `BlockedBy(BlockerRef::Visible)`, `MissingBlocker(Visible { task })`, `OpenChild(BlockerRef::Visible)` | `BlockedBy(BlockerRef::Restricted { board, state })`, `MissingBlocker(Restricted { board })`, `OpenChild(BlockerRef::Restricted { board, state })` — **never raw `NotReady` with `TaskId`** |
| Dependency cycle refusal (`TaskRefusal::Cycle`) | `CycleNode::Task { task }` | `CycleNode::RestrictedBoard { board }` (`docs/spec/tasks.md:154-155`) |
| Removal preview items & evidence | Full task ID, PR URL, head, merge SHA | `task: None, redacted: true, board`, `InclusionEvidence::Unknown { reason: EvidenceUnknown::RestrictedBoard }` — zero ID, PR URL, repo, SHA, or merge state |
| `TaskReadOp::PullThreads` | `(pr_url -> Vec<{ task, board, thread }>)` for readable boards | Tasks on unreadable boards are omitted completely (returns `[]` for that PR URL) |
| `TaskWhy` for a task on an unreadable board | Full `TaskWhySnapshot` | `TaskReadOutcome::Refused(TaskRefusal::NotAllowed { .. })` (does not confirm task existence) |

### 5.3 Non-Circular Cutover, Single `PERMISSIONS_VERSION` Owner, and Raw-Read Alignment

**Single owner of `PERMISSIONS_VERSION` (`4 -> 5`):** **`ants-nu3.4` (`ganondorf-wire`)**, reviewed by `ganondorf-auth`
and `rauru`.

**Non-circular rollout sequence (resolving `web-3g7 → .10 → .8 → .6` with zero circularity and zero `_m.*` leak window):**
Because `ants-web` builds against a pinned `ants-client` **release tag** (never `ants` `main` mid-epic,
`docs/spec/clients.md:139-141`) and hubs + the latest web page upgrade together before 1.0 (`clients.md:120-124`), the
dependency graph is strictly acyclic:

1. **`ants-nu3.4` (`ganondorf-wire`):** Single PR bumps `PERMISSIONS_VERSION` `4 -> 5`:
   - Adds `ants.taskread.*` / reply subjects to `for_user`, `for_assistant`, `for_web`, and `for_task_keeper`.
   - **Removes `$JS.API.DIRECT.GET.KV_ants_tasks` from `Permissions::for_web`** immediately in `PERMISSIONS_VERSION = 5`.
   - Defines `TaskReadOp::PullThreads { pr_urls: Vec<String> } -> PullThreadsSnapshot` so `ants-web` resolves PR-linked
     threads strictly through the keeper without raw `TASKS_BUCKET` access.
2. **`ants-nu3.6` (`ganondorf-auth`):** Proves BOTH `RedactingProjector` (allowed/denied fixtures, `ProjectedNotReady`,
   `CycleNode::RestrictedBoard`, `EvidenceUnknown::RestrictedBoard`, `PullThreads` filtering, `_PERSON` vs `_INBOX`
   reply isolation) AND the `PERMISSIONS_VERSION = 5` NATS ACL tests (proving a v5 web credential cannot direct-get raw
   `TASKS_BUCKET`, `_m.*`, `BOARDS_BUCKET`, `TASK_QUEUE_BUCKET`, or `FORGE_STATE_BUCKET`).
3. **`ants-nu3.8` (`ganondorf-tasks`):** Implements keeper `answer_read()` serving `ListMilestones`, `ShowMilestone`,
   `RemovalPreview`, `TaskWhy`, and `PullThreads` over `ants.taskread.*`.
4. **`ants-nu3.10` (`ganondorf-wire`):** Implements wasm32-clean `Client::pull_threads` and `Client::milestone*` in
   `ants-client`, verified with real keeper round trips.
5. **Release boundary & `web-3g7`:** Before deploying the `ants` release carrying `PERMISSIONS_VERSION = 5` to hubs,
   `ants-web` (`web-3g7`, or a small pre-cutover PR in `ants-web`) updates to that `ants-client` tag and switches
   PR-thread resolution to `Client::pull_threads`.

**Verifiable, authority-backed, restart-durable cutover preventing `WebRestricted` while pre-v5 Web JWTs remain valid:**
`DEVICES_BUCKET` is ONLY the human encryption-key directory (`ants-proto/src/lib.rs:398-407`,
`ants/src/people/devices.rs:50-54`): web credentials never bind an xkey (`docs/auth.md:338`), CLI-issued `--web`
credentials have no expiry (`expires_at: None`, `docs/auth.md:339`), prior renewed keys remain valid until expiry or
revocation (`credentials/issued.rs:85-88`), and recording a revocation in `revoked.json`/`ants_devices` does NOT prove
the cluster applied it (`docs/auth.md:170-193`). Therefore an empty `DEVICES_BUCKET` scan certifies nothing! We enforce
an authority-backed, restart-durable gate:

1. **Durable cutover certificate in `COLONY_SETTINGS_BUCKET`:** Add `#[serde(default, skip_serializing_if = "Option::is_none")]
   pub web_read_cutover: Option<WebReadCutover>` (`{ min_permissions_version: u32, certified_at: DateTime<Utc>,
   certified_by: UserId, authority_account_key: String, enforcement: CutoverEnforcement, retired_keys_count: u32 }`) to
   `ColonySettings` (human-written CAS, persists across restarts).
2. **Authority-backed certification (`ants auth retire-web-perms --before 5`):** Runs **only on the issuing authority**
   with complete access to `issued.jsonl` (`crates/ants/src/credentials/issued.rs:61-116`), `revoked.json`, and the
   auth directory's hub/host push configuration:
   - Scans **every** record in `issued.jsonl` where `record.web == true && record.perms.0 < 5` — explicitly including
     **all prior `renewed_from` keys** AND **non-expiring (`expires_at == None`) CLI-issued web keys**.
   - Treats a pre-v5 web key as retired **only** when EITHER:
     (a) `expires_at == Some(exp)` and `exp <= server_now` (strictly expired by NATS server clock), OR
     (b) the key is present in `revoked.json` **AND** cluster enforcement of that revocation snapshot is **affirmatively
         confirmed**: on a self-hosted colony, `ants auth push` succeeded against the hub's system account; on a shared
         cluster, `POST <revocation_url>` returned HTTP `200` with `{"applied": true, ...}` (`docs/auth.md:193`). A
         missing `revocation_url` or failed/503 push is **never** accepted as confirmed enforcement!
   - With `--revoke`, revokes any still-active pre-v5 web keys (including `expires_at == None` keys) and requires
     confirmed cluster push before stamping; without confirmation (or if any unretired key remains), exits non-zero
     listing every unretired key and writes **no** certificate.
   - Only when **zero** unretired pre-v5 web keys remain does it write `ColonySettings::web_read_cutover`
     (`min_permissions_version: 5`) to `COLONY_SETTINGS_BUCKET` (and `ants signer` at v5 never issues web JWTs below
     v5).
3. **Hard write & read verification (including on restart — NO incomplete `DEVICES_BUCKET` scan!):**
   - `ants board create/set --visibility web-restricted` verifies ONLY the durable `ColonySettings::web_read_cutover`
     certificate (`min_permissions_version >= 5`) and **HARD-REFUSES** when absent or `< 5` (never repeating an
     incomplete `DEVICES_BUCKET` scan!).
   - Inside the keeper (on startup, after restart, and on every `TaskReadRequest` / `TaskRequest`), if a board carries
     `BoardVisibility::WebRestricted` while `ColonySettings::web_read_cutover` is absent or `< 5`, the keeper **fails
     closed** for web reads (refusing `TaskReadOp` for web with `NotYetEnabled` and logging an operator error).
4. **Required `.6` test matrix (raw storage + projected views + restart):**
   - Raw NATS ACL denial for v5 web credentials on `TASKS_BUCKET` (`_m.*` and task keys), `BOARDS_BUCKET`,
     `TASK_QUEUE_BUCKET`, and `FORGE_STATE_BUCKET`.
   - Certification refusal across restart for: (a) an unexpired v4 web key present in `issued.jsonl` and unlisted in
     `DEVICES_BUCKET`, (b) a non-expiring (`expires_at: None`) CLI-issued v4 web key, (c) a prior renewed v4 web key
     (`renewed_from`), and (d) a revoked v4 web key whose cluster push failed or had no `revocation_url`.
   - Certification success only after expiry or confirmed cluster enforcement (`200 {"applied": true}` / self-hosted
     push), persisting `web_read_cutover` across restart and unlocking `BoardVisibility::WebRestricted` +
     `RedactingProjector` across all four read types and `Cycle` refusals.
   - Per-team / per-human exclusions remain explicitly deferred out of v1 (`Permissions::for_user` grants stream-wide
     `$JS.API.DIRECT.GET.KV_ants_{tasks,boards,task_queue}`, `docs/spec/tasks.md:156`).

---

## 6. Scope Removal, Release-Inclusion Evidence, and Anthub Contract (`ants-nu3.8.1`, `hub-m77`)

### 6.1 Preview → Apply, Exact `preview_digest` Binding, and Late-Merge Reconciliation

Removing work from a milestone (`RemoveTasks`, `Leave` with scoped tasks, or `Closed { duplicate_of }` Case 3 leaving a
milestone) NEVER deletes commits, closes tasks, mutates git, or calls a forge.

**Canonical `preview_digest` input (no collisions, no unrelated-colony churn):**
`preview_digest` is `"sha256:<64-hex>"` over canonical JSON of:

```rust
struct PreviewDigestInput {
    schema_version: u32,            // 1
    milestone: MilestoneId,         // binds to exact milestone
    milestone_seq: u64,             // _m.id.<M> key seq (NOT global log_seq!)
    phase: MilestonePhase,
    tasks: Vec<PreviewTaskDigest>,  // sorted by TaskId:
    //   task: TaskId,
    //   task_seq: u64,             // exact task key seq
    //   work_state: WorkState,     // unstarted | active | open_pr | merged | candidate
    //   was_blocker: bool,
    //   board_candidate: Option<(String, String)>, // (version, commit)
    //   affected_dependents: Vec<(TaskId, u64)>,
    //        // sorted by TaskId: every non-closed task X with explicit Blocks(`task`) AND
    //        // every non-closed parent P in `task.parents()` (both dotted `task.id.parent()`
    //        // AND explicit `DepKind::ParentChild` entries, matching `tasks.rs:1004-1012`),
    //        // each paired with its `graph_seq`!
    //   prs: Vec<(String, ObservedPrState, Option<String>, Option<String>)>,
    //        // sorted by canonical pr_url: (url, state, head, merge_sha)
}
```

- Unrelated edits elsewhere in the colony NEVER invalidate a preview.
- Any change to `_m.id.<M>`, any targeted task, any incoming gating dependency edge (`X -> D`, even though `D`'s own
  key did not change!), any linked PR's observed state/head/merge_sha, or any targeted board's pinned candidate commit
  immediately changes `preview_digest`.
- Two distinct task sets or milestones can never share a digest.
- **Duplicate close (`Closed { duplicate_of }` Case 3):** When `D` is in milestone `M` and `original` is in another
  milestone or on a non-participating board, `Closed` MUST include `removal_preview_digest: Option<String>` (obtained
  from `TaskReadOp::RemovalPreview { milestone: M, tasks: [D], .. }`) plus `approval` and `candidate_decision` when
  required; omitting or sending a stale digest returns `RemovalPreviewRequired` / `RemovalEvidenceChanged`.

**Honest concurrency boundary & phase-independent post-apply late-merge reconciliation (including `Complete`):**
- `DirectKv::append` fences **only `TASKS_BUCKET`**, NOT `FORGE_STATE_BUCKET`.
- Therefore, `preview_digest` guarantees rejection of **every PR merge, head update, dependency addition, or state
  change already observed in `TASKS_BUCKET` or `FORGE_STATE_BUCKET` at apply time** (`TaskRefusal::RemovalEvidenceChanged`).
  It cannot prevent a forge merge that commits after the keeper's last `FORGE_STATE_BUCKET` read or arrives late on the
  bus (even after candidate sign-off and `MilestoneOp::Complete`!).
- **Durable post-apply reconciliation across ALL phases (`Complete` included):** Whenever a removal applies with any
  open or unknown PR (`OpenPullRequest` or `Unknown`, whether `request_exclusion` was set or not), `_m.id.<M>` durably
  records:
  ```rust
  pub struct RemovalExposure {
      pub removal_seq: u64,
      pub task: TaskId,
      pub board: BoardPrefix,
      pub watched_prs: Vec<WatchedPr>,             // url, head_at_apply, state_at_apply
      pub outstanding_actions: Vec<OutstandingAction>, // e.g. DisarmAutoMergeOnForge
      pub late_merges: Vec<LateMergeObserved>,     // populated if a watched PR lands after apply
      pub late_merge_decision: Option<LateMergeResolution>, // ScopeOnlyAcknowledged | RevertTasks(ids) | DisableTask(id)
  }
  ```
- Inside `keeper/forge/waits.rs` (on every `FORGE_STATE_BUCKET` update and on `Keeper::repair()`), the keeper reconciles
  `watched_prs` across **EVERY milestone that holds an unresolved `RemovalExposure` — independently of `M.phase`
  (explicitly including `Complete`!)** until each watched PR reaches a terminal state (`Closed` without landing, or
  `Landed` with `RemovalLateMergeObserved` recorded):
  1. If a watched PR is later observed as `Landed` (in `FORGE_STATE_BUCKET` or via `TaskChange::Linked { merged }`), the
     keeper appends `MilestoneEvent::RemovalLateMergeObserved { removal_seq, task, pr_url, head, merge_sha, at }` to
     `_m.id.<M>` (permitted in **every** phase, `Complete` included; idempotent by `(removal_seq, pr_url, merge_sha)`).
  2. **Readiness & post-completion semantics:**
     - **Before `Complete`:** Automatically invalidates any pinned candidate on that board (`candidate.invalidated =
       Some(...)`), making the board and milestone `ready: false` until rebuilt, verified, and signed off.
     - **After `Complete`:** Does **not** silently reopen the completed milestone or re-focus any board. Instead, it
       records the immutable audit entry on `_m.id.<M>`, marks that board's historical candidate
       `candidate.invalidated = Some(...)` and sets `post_completion_exposure: true` / `ready: false`
       (`not_ready_reasons: [{ code: "post_completion_late_merge", count: N }]`) on `MilestoneSnapshot` so views
       truthfully warn that a removed PR landed after completion.
  3. **Notification & resolution authority:** `MilestoneSnapshot` surfaces `LateMergeWarning` across CLI, `ants chat`,
     MCP, and Web, and the keeper emits a one-time notice to the board's lead (or board owner if leadless, deduped in
     `FORGE_CURSORS_BUCKET`). Only an actor managing the affected task's board (`manages_board(by, B)`) may invoke
     `MilestoneOp::ResolveLateMerge { removal_seq, task, action: ScopeOnlyAck | CreateRevertTasks |
     CreateFeatureDisableTask, reason }` — explicitly permitted in **any** phase, including `Complete`, to record the
     human/lead decision and optionally create follow-up revert/disable tasks on board `B` (never erasing the audit
     entry or retroactively re-validating an invalidated candidate).

### 6.2 Evidence Classification Rules (`InclusionEvidence`)

Evaluated purely inside `crates/ants-daemon/src/tasks/keeper/forge/evidence.rs` from (a) `Task.links` and `Task.attempt`,
(b) `BoardParticipation.target_branch` and `CandidateRecord.attestation`, and (c) optional fresh (`< 5m`,
`forge/state.rs:22`) `FORGE_STATE_BUCKET`:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InclusionEvidence {
    VerifiedInCandidate {
        candidate_version: String,
        candidate_commit: String,
        pr_url: Option<String>,
        matched_sha: String,
    },
    Merged {
        pr_url: String,
        head: Option<String>,
        merge_sha: Option<String>,
        target_branch: Option<String>,
        candidate_inclusion: CandidateInclusion, // NotPinned | Unknown { reason }
    },
    OpenPullRequest {
        pr_url: String,
        head: Option<String>,
        auto_merge: ObservableAutoMerge, // Unknown | Unarmed | Armed | Queued
        outstanding_action: Option<OutstandingAction>,
    },
    NotMerged {
        branch: Option<String>,
        unpushed: Option<bool>,
    },
    Unknown { reason: EvidenceUnknown },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceUnknown {
    NoForgeOnBus,
    ForgeStale,
    ExternalForgeHost,
    PullMissingFromForgeState,
    NoCandidateAttestation,
    RestrictedBoard,
}
```

- **Squash merges:** Anthub records both `head` and `merge_sha` on `ForgePull` (`forge.rs:425, 435`) and `MergedPull`
  (`tasks.rs:435`). Matching either `merge_sha` or `pr_url` against `CandidateAttestation` handles squash merges cleanly.
- **Prior reverts:** Ants never inspects git history, so an external git revert does not erase a `Merged` link; an
  explicit revert task closed `Done` is linked on the removal record, and candidate re-verification attests rebuilt
  candidate contents.
- **Authorized disarming:** Ants NEVER calls the forge to disarm auto-merge. Exclusion on an open PR records
  `OutstandingAction::DisarmAutoMergeOnForge { pr_url, head, note }` and surfaces it across all clients until an
  authorized forge actor disarms it on the forge (e.g. `anthub pr merge --cancel <N>`).

### 6.3 Concrete Anthub Bus-Contract Gaps (for `hub-m77` Consumer Review)

`ants-nu3` ships with **zero required Anthub changes** — every missing field degrades cleanly to `Unknown` +
`OutstandingAction::DisarmAutoMergeOnForge`. Optional additive `ants-proto::forge` upgrades for `hub-m77` review:

| Gap in `ants-proto/src/forge.rs` at `8318695e` | Current behavior in `ants-nu3` | Optional additive bus-forge upgrade |
|---|---|---|
| `ForgePull` has no `auto_merge` / queue state (`Armed`/`Queued` exist only on 7d `ANTS_FORGE`, with no `Disarmed` event) | `auto_merge: Unknown`; exclusion always surfaces `OutstandingAction::DisarmAutoMergeOnForge` | Add `#[serde(default)] pub auto_merge: Option<ForgeAutoMergeState>` (`unarmed`, `armed`, `queued`) on `ForgePull` + `ForgeChange::Disarmed` |
| `ForgePull` has no `base_branch` | `target_branch` comes only from board metadata (`None` if unset) | Add `#[serde(default)] pub base_branch: Option<String>` on `ForgePull` |
| No bus-level candidate ancestry proof | Candidate inclusion requires exact `candidate.commit == merge_sha` or explicit `CandidateAttestation` | Out of scope for bus state (git ancestry stays in build/release scripts supplying `CandidateAttestation`) |

---

## 7. Shared Typed Contract (`ants-proto` & `ants-client`)

### 7.1 `ants-proto` Wire Types (Zero I/O, `wasm32`-clean)

1. **Mutations (`TaskOp` extensions over existing `TaskRequest` / `ants.taskadm.*`):**
   - `TaskOp::Milestone(MilestoneOp)`: `Create`, `Invite`, `Respond`, `Leave`, `SetBoardTarget`, `ScopeAdd`,
     `SetBlocker`, `RemoveTasks`, `ResolveLateMerge`, `Activate`, `Freeze`, `GrantException`, `RevokeException`,
     `RecordCandidate`, `VerifyCandidate`, `SignOffCandidate`, `CarryOver`, `Complete`.
   - `TaskOp::BoardFocus(FocusOp)`: `SetFocus { board, milestone, reason }`, `SetPolicy { board, spillover, backlog }`.
   - `TaskChange::Closed`: add `duplicate_of: Option<TaskId>`, `removal_preview_digest: Option<String>`,
     `approval: Option<ScopeApproval>`, `candidate_decision: Option<CandidateDecision>`,
     `removal_action: Option<RemovalAction>`.
   - `TaskChange::DuplicateDepReplaced { from: TaskId, to: TaskId }` (keeper-only internal reconcile change).
   - `TaskChange::AttemptStarted` and `TaskChange::Stalled`: each adds `#[serde(default, skip_serializing_if = "Option::is_none")] pub focus_seq: Option<u64>` (`Stalled.focus_seq` is set by `leads/follow.rs` on non-live `Ready`/`Pool` stalls and `None` on parked wait-deadline stalls).
   - `Task`: adds `#[serde(default)] pub graph_seq: u64` (settled ONLY on `Created`, `Closed`, `Reopened`, `DependencyAdded`, `DependencyRemoved`, `DuplicateDepReplaced`, or `Edited { kind }`) for deterministic `board_policy_seq(B)`.
   - **Extended `TaskOutcome` and `View::Stored`** (so allotted milestone IDs, focus updates, created follow-up tasks,
     and outstanding actions round-trip and replay identically on retry!):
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
             outstanding_actions: Vec<OutstandingAction>,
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
     `RemovalEvidenceChanged { changed_prs }`, `ApprovalRequired { board, milestone }`,
     `DecisionRequired { board, milestone }`, `BoardNotReady { board, reasons }`, `NotYetEnabled { what }`; extend
     `Cycle { path: Vec<CycleNode> }` (redacted for unreadable boards).
2. **Authorized Reads (`TaskReadRequest` / `TaskReadReply` over `ants.taskread.*`):**
   - `TaskReadOp::ListMilestones { board, phase }` -> `MilestoneListSnapshot`
   - `TaskReadOp::ShowMilestone { milestone, board }` -> `MilestoneSnapshot`
   - `TaskReadOp::RemovalPreview { milestone, tasks, request_exclusion }` -> `RemovalPreview`
   - `TaskReadOp::TaskWhy { task }` -> `TaskWhySnapshot { log_seq, ready_reasons: Vec<ProjectedNotReady>, focus_hold: Option<FocusHold>, dispatch_rank: Option<DispatchRank>, waiting_on_prereqs: Vec<BlockerRef> }`
   - `TaskReadOp::PullThreads { pr_urls: Vec<String> }` -> `PullThreadsSnapshot` (replaces direct `KV_ants_tasks` reads in `ants-web`)
   - Every read response carries `log_seq: u64` (`view.upto`) and `as_of: DateTime<Utc>` (NATS server clock).

### 7.2 `ants-client` Shared API (`crates/ants-client/src/client/milestones.rs`)

All methods compile cleanly on `wasm32-unknown-unknown` and automatically route to the session's credential class
(`ants.taskread.<human>.person` → `_PERSON.<human>.taskread` for CLI/`ants chat`; `ants.taskread.<human>.web` →
`_INBOX.<human>.taskread.web` for web sessions):
- `Client::milestones(&self, board, phase) -> Result<MilestoneListSnapshot, Error>`
- `Client::milestone(&self, id, board) -> Result<MilestoneSnapshot, Error>`
- `Client::removal_preview(&self, id, tasks, request_exclusion) -> Result<RemovalPreview, Error>`
- `Client::task_why(&self, task) -> Result<TaskWhySnapshot, Error>`
- `Client::pull_threads(&self, pr_urls) -> Result<PullThreadsSnapshot, Error>`
- Pure shared derivation helpers in `crates/ants-client/src/milestones.rs`:
  `original_commitment_progress(counts)`, `board_readiness_summary(board)`, `aggregate_readiness_summary(snapshot)`.

---

## 8. Exact Fixture Shapes & Consumer Reference (`ants-nu3.4`, `.6`, `.10`, `hub-m77`, `web-l2j`)

Canonical versioned fixtures live in `crates/ants-proto/tests/fixtures/milestones/` (reused by `.4`, `.6`, `.10`, `.11`,
`.14`, and `web-3g7`).

### 8.1 Fixture 1: Three-Board Shared `MilestoneSnapshot` (`ants`, `hub`, `web` + Restricted Redaction)

One shared milestone `"Sign-up on the host"` (`ms-k4p`) in `release_candidate` (entered when `ants` recorded `0.9.0-rc.1`;
`hub` has not yet recorded its candidate; `web` is unversioned and `pending` on `ms-msg`). Projected for a restricted
web viewer (`alice`, `web: true`) where board `hub` has `BoardVisibility::WebRestricted`:

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "as_of": "2026-12-14T18:00:00Z",
  "viewer": { "by": "alice", "web": true, "restricted_boards": ["hub"] },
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
      "target_branch": "main",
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
      "tasks": [
        {
          "id": "ants-a1",
          "title": "Publish accounts directory records in ants-proto",
          "state": "waiting",
          "kind": "task",
          "priority": 1,
          "is_blocker": true,
          "in_original_commitment": true,
          "freeze_exception": null,
          "dispatch_rank": 1,
          "focus_hold": null,
          "waiting_on_prereqs": []
        }
      ],
      "redacted_counts": {}
    },
    {
      "board": "hub",
      "readable": false,
      "participation": "accepted",
      "local_owner": "daruk",
      "release_version": "1.4.0",
      "target_branch": "main",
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
      "tasks": [],
      "redacted_counts": { "done": 4, "open": 1, "waiting": 1 }
    },
    {
      "board": "web",
      "readable": true,
      "participation": "accepted",
      "local_owner": "mipha",
      "release_version": null,
      "target_branch": null,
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
      "tasks": [
        {
          "id": "web-w4",
          "title": "Show sign-up pairing state",
          "state": "open",
          "kind": "task",
          "priority": 2,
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
          "waiting_on_prereqs": [{ "kind": "restricted", "board": "hub", "state": "open" }]
        }
      ],
      "redacted_counts": {}
    }
  ]
}
```

### 8.2 Fixture 2: `RemovalPreview` (Merged, Open PR, Unknown External Host, and Restricted Board)

```json
{
  "schema_version": 1,
  "log_seq": 415,
  "milestone_seq": 398,
  "as_of": "2026-12-14T18:05:00Z",
  "milestone": "ms-k4p",
  "phase": "release_candidate",
  "preview_digest": "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a",
  "approval_required": true,
  "candidate_decision_required_boards": ["ants"],
  "candidate_invalidation_boards": ["ants"],
  "items": [
    {
      "task": "ants-a3",
      "redacted": false,
      "board": "ants",
      "work_state": "merged",
      "was_blocker": true,
      "affected_dependents": [{ "kind": "visible", "task": "web-w7", "board": "web", "state": "open" }],
      "evidence": {
        "kind": "merged",
        "pr_url": "https://anthub.quangle.net/quang/ants#199",
        "head": "aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111",
        "merge_sha": "bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222",
        "target_branch": "main",
        "candidate_inclusion": { "status": "unknown", "reason": "no_candidate_attestation" }
      },
      "may_still_ship_warning": true,
      "allowed_actions": ["scope_only", "create_revert_tasks", "create_feature_disable_task", "cancel"]
    },
    {
      "task": "ants-a4",
      "redacted": false,
      "board": "ants",
      "work_state": "open_pr",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "kind": "open_pull_request",
        "pr_url": "https://anthub.quangle.net/quang/ants#204",
        "head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
        "auto_merge": "unknown",
        "outstanding_action": {
          "kind": "disarm_auto_merge_on_forge",
          "pr_url": "https://anthub.quangle.net/quang/ants#204",
          "head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
          "note": "Disarm automatic merge on the forge by an authorized actor; Ants cannot observe armed state."
        }
      },
      "may_still_ship_warning": false,
      "allowed_actions": ["scope_only", "cancel"]
    },
    {
      "task": "web-w2",
      "redacted": false,
      "board": "web",
      "work_state": "unknown",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "kind": "unknown",
        "reason": "external_forge_host"
      },
      "may_still_ship_warning": true,
      "allowed_actions": ["scope_only", "create_revert_tasks", "create_feature_disable_task", "cancel"]
    },
    {
      "task": null,
      "redacted": true,
      "board": "hub",
      "work_state": "unknown",
      "was_blocker": false,
      "affected_dependents": [],
      "evidence": {
        "kind": "unknown",
        "reason": "restricted_board"
      },
      "may_still_ship_warning": true,
      "allowed_actions": ["cancel"]
    }
  ]
}
```

### 8.3 Fixture 3: Redacted `TaskWhySnapshot` (with `ProjectedNotReady` + `FocusHold`)

```json
{
  "schema_version": 1,
  "log_seq": 412,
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

### 8.4 Fixture 4: `PullThreadsSnapshot` (`TaskReadOp::PullThreads`, Web Replacement for Raw `KV_ants_tasks`)

```json
{
  "schema_version": 1,
  "log_seq": 412,
  "as_of": "2026-12-14T18:00:00Z",
  "pulls": [
    {
      "pr_url": "https://anthub.quangle.net/quang/ants#199",
      "threads": [
        {
          "task": "ants-a3",
          "board": "ants",
          "thread": "01a27594-4bcd-769d-ace1-3bba79a4f0a9",
          "assignee": { "kind": "ant", "ant": "ganondorf-wire" }
        }
      ]
    },
    {
      "pr_url": "https://anthub.quangle.net/quang/anthub#151",
      "threads": []
    }
  ]
}
```
*(In Fixture 4, `anthub#151` belongs to restricted board `hub`, so `threads` is empty for the restricted web viewer — zero
task ID or thread ID leakage!)*

### 8.5 Consumer Review Reference Checklists

- **For `hub-m77` (Anthub lead & spec owner):**
  1. Confirm per-board authority (`manages_board(hub)` only) and single-focus non-displacement when `hub` focuses on
     another milestone (`§3.1`, `§3.2`).
  2. Confirm independent `--release-version` (`hub: 1.4.0` vs `ants: 0.9.0` vs unversioned `web`) implies zero Anthub
     tagging, release, or deployment (`§2.1`, `§6.1`).
  3. Review `§6.1`–`§6.3` (`preview_digest`, honest `TASKS_BUCKET`-only CAS vs post-apply `LateMergeObserved`
     reconciliation, `InclusionEvidence`, `OutstandingAction::DisarmAutoMergeOnForge`, and the optional additive
     `ForgePull.{auto_merge, base_branch}` / `ForgeChange::Disarmed` gaps).
- **For `web-l2j` (Ants Web lead & architect):**
  1. Confirm Fixtures 1–4 (`MilestoneSnapshot`, `RemovalPreview`, `TaskWhySnapshot`, `PullThreadsSnapshot`) supply every
     binding needed for `web-3g7`.
  2. Confirm migrating `ants-web`'s PR-linked thread lookup to `Client::pull_threads` (`TaskReadOp::PullThreads`) in
     `web-3g7` at the `PERMISSIONS_VERSION = 5` release boundary (`§5.3`) so `Permissions::for_web` cleanly retires raw
     `$JS.API.DIRECT.GET.KV_ants_tasks`.
  3. Confirm credential reply isolation (`_INBOX.<human>.taskread.web` vs `_PERSON.<human>.taskread`), read-only
     enforcement, and `wasm32-unknown-unknown` compatibility (`§5.1`, `§7.2`).

---

## 9. Failure, Restart, and Recovery Matrix

| Failure / Race Case | Behavior & Recovery |
|---|---|
| **Keeper crashes after primary append during `Activate` / `Leave` / `Complete` / `CarryOver` / `RemoveTasks` (revert/disable) / `Closed(duplicate_of)`** | Next keeper runs `catch_up()` + `reconcile_pending()` **before** `view.stored()`, `decide()`, `answer_read()`, or `queue::sync`. All multi-key ops carry durable `PendingOp` (with pre-allotted `reserved_id` + `origin_token` for follow-ups, `explicit_dependents` + `parent_blocks_targets` for duplicates, and `ClearFocus`/`AutoFocus` for focus). Client retries same `request.id` and gets the complete `MilestoneApplied` / `Applied` outcome. |
| **Queue sync fails after focus switch, freeze, or scope edit commits (or lead races a freeze → unhold cycle)** | `TASKS_BUCKET` holds authoritative state and deterministic `board_policy_seq(B)`. Stale `AttemptStarted` fails (`MilestoneHeld` or `QueueStale`); stale non-live `Stalled` fails (`MilestoneHeld` if held, or `QueueStale` if `stalled.focus_seq != Some(board_policy_seq(B))`, preserving parked wait-deadline stalls where `focus_seq: None`). Both trigger best-effort board sync and 60s `Keeper::repair` rebuilds the whole queue. |
| **Missed delete during freeze followed by unhold / restart** | `queue::write` checks `old.focus_seq >= last_unheld_seq(T)` before preserving `old.since`. A missed freeze delete followed by unhold (even across restart) resets `since = now.max(last_unheld_at(T))`, preventing immediate false stalls. |
| **Two keepers race `Activate` / `SetFocus` / `AttemptStarted` or process `[focus@100, note@101]` in 1 vs 2 batches** | Both append to `TASKS_BUCKET` expecting `view.upto`; loser catches up and re-runs `decide()`. Because `board_policy_seq(B)` is a pure function of key-settled `updated_seq`/`last_seq`/`phase_seq`/`graph_seq`, 1-batch, 2-batch, and cold-restart keepers all compute the exact same revision (`100`). |
| **PR merges or incoming dependency `X -> D` is added before `RemoveTasks` apply (already observable)** | Keeper re-reads live `TASKS_BUCKET` + `FORGE_STATE_BUCKET`; `preview_digest` (which binds `affected_dependents` and per-PR state/head/merge_sha) mismatches and refuses apply with `TaskRefusal::RemovalEvidenceChanged`. |
| **PR merges AFTER keeper's last `FORGE_STATE_BUCKET` read (or bus publication arrives after `Complete`)** | `RemovalExposure.watched_prs` persists on `_m.id.<M>` and is reconciled by `keeper/forge/waits.rs` and `Keeper::repair` **regardless of phase (`Complete` included)**. Appends `RemovalLateMergeObserved`, invalidates pinned/historical candidate readiness (`post_completion_exposure: true` if `Complete`, without silently reopening), surfaces `LateMergeWarning` on all clients, and notifies the board lead once to record `ResolveLateMerge` (authorized to `manages_board(by, B)` in any phase). |
| **`FORGE_STATE_BUCKET` missing (no forge) or announcement stale (`>= 5m`)** | Removal preview reports `InclusionEvidence::Unknown { NoForgeOnBus | ForgeStale }` for non-merged PRs; task log's own `MergedPull` link still reports `Merged`. Never crashes, never blocks planning/dispatch. |
| **Full colony / keeper / client restart** | `View::start` loads all tasks, `_m.id.*`, and `_m.focus` from `TASKS_BUCKET` in one `lasts(">")` pass; `reconcile_pending()` finishes any interrupted multi-key op; `queue::rebuild` restores `TASK_QUEUE_BUCKET`; CLI, `ants chat`, MCP, and Web all read the exact same `log_seq` snapshot. |

---

## 10. Surfaces (`docs/spec/clients.md`)

Confirmed surface implementation order: **`.11` (`ants chat` Work views)** → **`.12` (CLI + `/milestone` slash commands
and `tui/parity.rs` mappings)** → **`.13` (MCP tools)**.

| Surface | Offering | Parity & Verification |
|---|---|---|
| **`ants chat` Work views (`.11`) & `/milestone` (`.12`) (`crates/ants/src/tui/`)** | `.11` adds the Milestones Work view (board-local and combined progress, original commitment vs added/completed/failed/removed/carried over, focus & owner, independent release targets, blockers, pending reviews, dependencies, readiness, hold reasons, late-merge warnings, removal preview with evidence + confirmation, and explicit candidate `record`, `verify`, and `sign-off` actions). `.12` wires `/milestone` slash commands covering every CLI subcommand (including `/milestone candidate record|verify|sign-off`) and updates `tui/parity.rs`. Untrusted text scrubbed via `ants_proto::text`. | Mapped in `crates/ants/src/tui/parity.rs` (`CLI` in `.12`, `MCP` in `.13`); parity test green with 0 `Missing` rows. |
| **CLI (`.12`) (`crates/ants/src/cmd/milestone.rs`, `task.rs`, `auth.rs`, `board.rs`)** | `ants milestone` subcommands (`create`, `list`, `show`, `invite`, `accept`, `decline`, `leave`, `scope-add`, `blocker`, `remove [--preview]`, `resolve-late-merge`, `activate`, `focus`, `policy`, `freeze`, `exception`, `candidate record`, `candidate verify`, `candidate sign-off`, `carryover`, `complete`) with `--release-version` per board (`ants --version` unchanged at `cli.rs:38`). `ants task create/update --milestone`, `ants task close --duplicate-of`, `ants task why` showing `ProjectedNotReady` + `FocusHold`. `ants auth retire-web-perms --before 5` and `ants board set --visibility web-restricted` (hard-gated on cutover). All support `--json`. | Every long flag documented in `README.md` / `docs/` (`cli.rs:574` test); every subcommand mapped in `tui/parity.rs` in `.12`. |
| **MCP tools (`.13`) (`crates/ants-daemon/src/mcp/`)** | New `milestone` tool (read actions: `list`, `show`, `removal_preview`; authorized lead write actions matching `§3.2`, explicitly including `candidate_record`, `candidate_verify`, `candidate_sign_off`, and `resolve_late_merge`) + `task` tool additions (`why` includes `FocusHold`, `close` adds `duplicate_of`, `create`/`update` add `milestone`). Preserves `WriterTrust` untrusted-thread refusal (`mcp/tasks.rs:58-76`) and trail-gate rules. | Mapped to `/milestone` in `tui/parity.rs` `MCP` table in `.13`; documented in `docs/architecture/mcp-tools.md`. |
| **Web client (`ants-web`, `web-3g7`)** | Read-only milestone list, detail, per-board/aggregate readiness, original commitment breakdown, holds, blockers, late-merge exposure, and redacted stubs via `ants-client` wasm32 bindings over `ants.taskread.<human>.web` (`_INBOX.<human>.taskread.web`). Uses `Client::pull_threads` in place of direct `KV_ants_tasks` gets. | Verified against shared `crates/ants-proto/tests/fixtures/milestones/` fixtures (`web-l2j`, `web-3g7`, `ants-nu3.16`). |
| **Admin orders** | None: milestones belong to boards and tasks under board/team/human rights via the keeper and act on no machine (`docs/spec/tasks.md:517`). | — |
| **`ants doctor`** | Nothing new for planning choices (`docs/spec/tasks.md:518-519`); existing task-log/keeper health checks cover `TASKS_BUCKET`. | — |
| **Docs & `contrib/skills/` (`.12`, `.13`, `.15`)** | Update `docs/tasks.md`, `docs/cli.md`, `README.md`, `docs/architecture/mcp-tools.md` (rules, dispatch decision table, rollout, three-board example with distinct `--release-version` and unversioned board, non-publishing note). Update `contrib/skills/ants-tasks/SKILL.md`. | Tested in `ants-nu3.12`, `.13`, `.15`. |

---

## 11. Crate-by-Crate Changes, Test Seams, and Rollout

| Crate | Modules added / changed | Key test seams |
|---|---|---|
| `ants-proto` | `tasks/milestone.rs`, `tasks/read.rs` (`TaskReadRequest`/`Reply`, `ReadScope`, `RedactingProjector`, `ProjectedNotReady`, `PullThreadsSnapshot`), `tasks/event.rs` (`duplicate_of`, `DuplicateDepReplaced`, `focus_seq`), `tasks/request.rs` (`dispatch_rank`, `focus_seq`, `due_order`, `MilestoneApplied`/`FocusApplied`), `tasks.rs` (`BoardVisibility`), `subject.rs` (`taskread*`, `_PERSON.*.taskread`), `permissions/{mod,user,human,web,services,assistant}.rs` (`PERMISSIONS_VERSION = 5`) | Round-trip serialization, canonical JSON fixtures 1–4 in `tests/fixtures/milestones/` (`.4`); pure state-machine & rights tables (`.5`); duplicate-close graph/scope/authority/cycle tests (`.8.2`); visibility redaction & NATS ACL isolation tests (`.6`); policy, review-freeze, & tie-order tables (`.7`). |
| `ants-client` | `client/milestones.rs` (`taskread` RPC methods including `pull_threads`), `milestones.rs` (shared progress/readiness helpers) | Fixture parity tests, `wasm32-unknown-unknown` build, real keeper round trips + restart checks (`.10`). |
| `ants-daemon` | `tasks/view.rs` (`_m.id.*`, `_m.focus`, `board_policy_seq`, `last_unheld`, symmetric-diff + board-wide `touched_with_milestones`, `StoredOutcome`), `tasks/keeper.rs` (`reconcile_pending`, `answer_read`, `AttemptStarted` + `Stalled` policy validation, `MILESTONE_DISPATCH_ENABLED` gate), `tasks/keeper/forge/evidence.rs` & late-merge watcher in `forge/waits.rs` (`.8.1`), `tasks/queue.rs` (`.9.1`), `tasks/dispatch.rs` & `dispatch/follow.rs` (`.9`), `mcp/tasks.rs` & `mcp/milestones.rs` (`.13`) | Real JetStream storage tests: concurrent activation/leave/focus CAS, crash-before-reconcile & retry-after-partial-reconciliation recovery (`.8`); isolated evidence/merge-race/late-merge/unknown tests (`.8.1`); incremental vs `queue::rebuild` equivalence (including freeze with backlog + reviews, diamond edge removal, missed-delete unhold `since` reset, held-task zero-stall tests) (`.9.1`); stale-queue race vs `AttemptStarted` and `Stalled` + `scripts/check.sh --footprint` (`.9`); MCP schema/auth/untrusted tests (`.13`). |
| `ants` (CLI & TUI) | `cmd/milestone.rs`, `cmd/task.rs`, `cli.rs`, `tui/work.rs`, `tui/milestone.rs`, `tui/command/slash.rs`, `tui/parity.rs` | TUI navigation/reconnect/redaction/terminal-safe rendering (`.11`), CLI flag parsing (`--release-version` vs `--version`), removal preview UX, `readme_or_docs_name_every_long_flag`, `tui/parity.rs` (`.12`), throwaway-colony E2E topology (`.14`). |

---

## 12. Downstream Task Boundary Flags (for `ants-nu3.3` Reconciliation)

1. **`ants-nu3.4` (`ganondorf-wire`) — single owner of `PERMISSIONS_VERSION` (`4 -> 5`):** Owns the wire types,
   `TaskOutcome::{MilestoneApplied, FocusApplied}`, `TaskChange::Closed.{duplicate_of, removal_preview_digest, ...}`,
   `TaskChange::DuplicateDepReplaced`, `TaskDue.{dispatch_rank, focus_seq}`, `TaskChange::AttemptStarted.focus_seq`,
   `TaskChange::Stalled.focus_seq`, `Task.graph_seq`, `BoardVisibility` (`Colony | WebRestricted`),
   `ColonySettings::web_read_cutover`, `TaskReadRequest`/`TaskReadReply` (including `ProjectedNotReady` and
   `PullThreads`), credential-isolated reply subjects (`_PERSON.<human>.taskread` vs `_INBOX.<human>.taskread.web` vs
   `_INBOX.<ant>.taskread`), keeper read-only `COLONY_SETTINGS_BUCKET`, retiring raw `$JS.API.DIRECT.GET.KV_ants_tasks`
   from `Permissions::for_web`, and canonical JSON Fixtures 1–4 in `crates/ants-proto/tests/fixtures/milestones/`.
2. **`ants-nu3.5` (`ganondorf-tasks`) & `ants-nu3.8.2` (`ganondorf-tasks`):** `.5` owns core milestone participation,
   focus, lifecycle, and removal transitions; **`.8.2` owns duplicate-close rules** (consuming `.4` types and `.5` scope
   transitions, including intended wait-graph cycle preflight BEFORE coalescing so `X` with `Blocks(D)` + `ParentChild(O)`
   is refused as a cycle, coalescing only same-direction `Blocks(O)` and upgrading `Related`/`DiscoveredFrom(O)` in
   place per `tasks.rs:1283-1296`, covering both dotted and explicit `ParentChild` via `D.parents()`, checking
   `MAX_TASK_DEPS = 64`, blocker-mark transfer, and Case-3 removal preview/approval integration for `.8`).
3. **`ants-nu3.6` (`ganondorf-auth`):** Proves `RedactingProjector` across all four read shapes and
   `CycleNode::RestrictedBoard`, NATS ACL tests verifying reply isolation (`_PERSON` vs `_INBOX`) and locked-down
   `for_web`, and authority-backed `web_read_cutover` certification (`issued.jsonl` + confirmed hub/host enforcement,
   tested with an unexpired unlisted v4 web key, a non-expiring `expires_at: None` key, a prior `renewed_from` key, and
   an unapplied revocation across restart, with board clients verifying the durable certificate instead of scanning
   `DEVICES_BUCKET`).
4. **`ants-nu3.8` (`ganondorf-tasks`) & `ants-nu3.8.1` (`ganondorf-daemon`):** `.8` owns single-stream `TASKS_BUCKET`
   persistence, `reconcile_pending()` barrier (covering `AutoFocus`, `ClearFocus`, `CarryOverIn`, pre-allotted
   `CreateFollowUpTasks`, and preflighted `DuplicateResolve`), `StoredOutcome` replay after partial reconciliation,
   `answer_read()`, and `MILESTONE_DISPATCH_ENABLED = false`. `.8.1` owns `keeper/forge/evidence.rs` (`preview_digest`
   binding `affected_dependents` including both `Blocks` dependents and `D.parents()`) + phase-independent
   `RemovalLateMergeObserved` reconciliation (including `Complete` milestones) in `keeper/forge/waits.rs` behind a clean
   trait seam consumed by `.8`.
5. **`ants-nu3.9.1` (`ganondorf-tasks`) & `ants-nu3.9` (`ganondorf-daemon`):** `.9.1` implements board-wide invalidation
   on phase/focus/policy changes, strictly monotonic batch-independent/restart-identical `board_policy_seq(B)` using
   `Milestone::board_last_seq` (tested across 1-batch vs 2-batch catch-up, departed-membership `80 -> 90 -> 100`
   round-trip with old stall rejected and two repairs preserving the fresh `since`, and cold restart), missed-delete
   unhold `since` reset, and held-task zero-stall tests. `.9` implements `dispatch::next`, `leads/follow.rs` populating
   `Stalled.focus_seq` on non-live stalls, `QueueStale` / `MilestoneHeld` validation for BOTH `AttemptStarted` and
   `Stalled`, and flips `MILESTONE_DISPATCH_ENABLED = true`.
6. **Surface sequencing (`.11` → `.12` → `.13`):** `.11` lands `ants chat` Work views (including candidate
   record/verify/sign-off); `.12` lands CLI + `/milestone` slash commands + `tui/parity.rs` CLI parity + `ants auth
   retire-web-perms`; `.13` lands MCP `milestone` + `task` additions + `tui/parity.rs` MCP parity.
7. **Spec confirmation requested from Riju during PR review:** `docs/spec/tasks.md:109, 205` states a board with no
   active milestone keeps today's order unchanged, while `150-152, 173-174` states a frozen milestone's freeze binds its
   scoped tasks on every board, focused on it or not. This design enforces a frozen milestone's freeze on its own scoped
   tasks even when their home board has no active focus (leaving all other tasks on that board untouched).
8. **Consumer tasks (`hub-m77`, `web-l2j`, `web-3g7`):** Zero Anthub code changes block `ants-nu3` v1 (`hub-m77` reviews
   optional additive `ForgePull.{auto_merge, base_branch}` / `ForgeChange::Disarmed`). `web-l2j` confirms
   `Client::pull_threads` (`PullThreadsSnapshot`) covers `ants-web`'s existing `KV_ants_tasks` lookup so `web-3g7`
   migrates cleanly at the `PERMISSIONS_VERSION = 5` release boundary without circularity.
