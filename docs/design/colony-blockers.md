# Design: Colony-wide blocker detection and lead routing

Design for [docs/spec/tasks.md](../spec/tasks.md#stalls-and-the-leads-digest) and
[docs/spec/README.md](../spec/README.md#principles) (`ants-w62`, core reliability epic `ants-ik7`; baseline
`origin/main` at `937a7d07`). Coordinates with wait-cycle prevention (`ants-9l7`), bounded reload drains and readiness
reporting (`ants-mr9`, `ants-mdu`, `ants-557`, `ants-c4u`), unavailable-specialist handoff (`ants-r5l`), wake recovery
and turn-end reconciliation (`ants-q5y`, `ants-ps0`), and bus-forge contract follow-ups (`hub-q3o`, `hub-o6r`,
`hub-ooe`, `hub-2f6`; see [forge-waits.md](forge-waits.md)).

## Problem and invariants

At `937a7d07`, the lead's loop (`crates/ants-daemon/src/tasks/leads.rs` and `leads/follow.rs`) covers stalled tasks,
explicitly held assignees, and unrouted pool tasks on one lead's own boards. Production incidents (`ants-ik7`) exposed
nine structural gaps:

| # | Baseline gap at `937a7d07` | Code anchor | Operational failure |
|---|---|---|---|
| 1 | In-memory-only dedup state | `crates/ants-daemon/src/tasks/leads/follow.rs:42-49`, [docs/tasks.md](../tasks.md#limits) | Daemon restart wipes dedup state and re-fires digests and notices. |
| 2 | Polling-only 60s loop | `crates/ants-daemon/src/tasks/leads/follow.rs:55-60`, `leads.rs:42` | Up to 60s lag despite ordered-consumer rights already granted on `TASK_QUEUE_BUCKET`, `TASKS_BUCKET`, and `COLONY_BUCKET`. |
| 3 | Local wall clock | `crates/ants-daemon/src/tasks/leads/follow.rs:99` (`Utc::now()`) | Host clock skew corrupts elapsed durations and liveness checks. |
| 4 | Silent read failures | `leads/follow.rs:78-81` (`board_tasks` error dropped; `tasks.unreadable` discarded), `leads/follow.rs:87-90` (`colony` error → `Vec::new()`), and `leads/follow.rs:117-122` (`entries()` logs and drops failed `due(holder)` reads) | Transient `COLONY_BUCKET` errors flag every ant as `"served by no daemon"`; unreadable task records disappear; a failed `due(holder)` read drops a holder's queue rows, falsely implying spare capacity/idleness or clearing prior incidents. |
| 5 | Own-boards-only read scope | `crates/ants-daemon/src/tasks/leads/follow.rs:77-82` | Cannot detect wait cycles spanning peer boards (`ants-9l7`). |
| 6 | Heartbeat-only liveness | `leads.rs:268-284` (`hold_of`), `ants-proto/src/colony.rs:25-126` | Fresh `heartbeat_at` passes `is_live`, hiding workers stuck draining or unable to accept new work (`ants-mr9`, `ants-mdu`). |
| 7 | Blind to fired waits and unstarted wakes | `leads.rs:88-113` (`Clocks::overdue` returns `None` for `WaitFired` and `Running`) | Accepted wakes that never reach harness start (`ants-q5y`) or race turn end (`ants-ps0`) stay invisible. |
| 8 | Flat digest lines | `leads.rs:173-179` (`Item { line: String }`) | No structured owner, fence, head, PR, source timestamps, elapsed time, visibility scope, evidence links, or safe action. |
| 9 | Missing forge contracts | `ants-proto/src/forge.rs:413-438` (`ForgePull`), `502-526` (`ForgeRun`) | Current bus-forge records cannot prove a continuous 10-minute unarmed eligible PR interval (`hub-o6r`/`hub-ooe`) or independent per-test CI recurrence (`hub-2f6`). |

This design extends existing lead-digest and task-keeper behavior across boards under seven invariants:

1. **Zero new NATS permissions, zero `PERMISSIONS_VERSION` bump, and zero release gates in v1.** Every v1 read, watch,
   and persistence key uses permissions already granted by `Permissions::for_user()` and
   `Permissions::for_task_keeper()` at `937a7d07`.
2. **Strict two-plane ACL isolation.** `Permissions::for_user()` never gains `FORGE_STATE_BUCKET`,
   `FORGE_CURSORS_BUCKET`, or `ANTS_FORGE` rights (`crates/ants-operator/src/auth/tests/forge.rs:121-126`). All forge-sourced
   blocker checks evaluate inside the task keeper (`crates/ants-daemon/src/tasks/keeper/forge/`), never in a user or
   lead daemon, and Ants makes zero HTTP or RPC calls to any forge ([forge-waits.md](forge-waits.md)).
3. **NATS server clock only.** Every elapsed time, freshness check, and incident timestamp comparison uses the NATS
   server timestamp from `$JS.API.STREAM.INFO.<stream>` (`ts`). If the server clock is unavailable, time-dependent
   detectors transition to `Unknown { ClockUnavailable }` rather than falling back to host `Utc::now()`.
4. **Fail closed to `Unknown` on stale, missing, or partial data.** Read errors (board, colony, per-holder `due(holder)`,
   or forge announcement), unreadable task records, missing or truncated wake coverage, missing forge contract fields,
   or stale forge announcements (`>= 5m`) never emit a blocker alert, never trigger a retry or escalation, never imply
   worker capacity/idleness, and never clear an active incident. Clearance requires fresh affirmative evidence. On a
   colony with no forge (`FORGE_STATE_BUCKET` absent or no `meta.<source>` announcements), forge-only Cases 4–5 are
   `NotApplicable` and emit nothing (zero permanent `Unknown` noise per
   [docs/spec/tasks.md](../spec/tasks.md#guards), `ants-lxj`).
5. **Single source of truth per detector.** Cycle detection consumes `ants-9l7`'s shared graph finder in `ants-proto`;
   readiness consumes `ants-mr9` / `ants-mdu` fields on `ColonyEntry`; wake progress consumes `ants-q5y` lifecycle
   telemetry without breaking `MessageMark` withdrawal invariants; pure blocker derivation lives in `ants-client`
   (I/O-free, `wasm32-unknown-unknown`-clean).
6. **Read-only within existing authority.** Blocker detection never steals live attempts, cancels healthy peer work,
   auto-restarts daemons, clears review gates, auto-arms/approves/merges pull requests, or triggers CI retries. It
   routes evidence to the responsible lead first and climbs to the board owner only when unacted on.
7. **Visibility, leadless-board rule, redaction, and untrusted-data safety.** Untrusted task titles/bodies are omitted;
   external strings are scrubbed with `Redactor` and bounded; cross-board peer tasks outside a lead's `chain()` are
   redacted; boards with no lead (`leads::chain().is_empty()`) get no blocker alerts, digests, or owner notices
   ([docs/spec/tasks.md](../spec/tasks.md#boards)); team and board ownership are re-verified immediately before
   delivery.

---

## Architecture: two-plane evaluation boundary

Detection partitions strictly along existing NATS ACL boundaries:

```text
Plane A: Lead Daemon (tasks/leads.rs + leads/follow.rs)     Plane B: Task Keeper (tasks/keeper/ + keeper/forge/blockers.rs)
ACL: Permissions::for_user() (unchanged)                    ACL: Permissions::for_task_keeper() (unchanged)
-------------------------------------------------------     ---------------------------------------------------------------
Reads (already granted):                                    Reads (already granted):
- TASKS_BUCKET (all readable boards, DIRECT.GET + watch)    - FORGE_STATE_BUCKET (DIRECT.GET + watch + STREAM.INFO)
- BOARDS_BUCKET, TEAMS_BUCKET (DIRECT.GET)                  - TASKS_BUCKET, BOARDS_BUCKET, TEAMS_BUCKET
- TASK_QUEUE_BUCKET (DIRECT.GET + watch + STREAM.INFO)      - HUMANS_BUCKET, IDENTITIES_BUCKET
- COLONY_BUCKET (DIRECT.GET + watch)                        Persists (already granted, lasting — never expires):
- Durable batch/receipt ledger via subject::taskadm         - FORGE_CURSORS_BUCKET: blocker_ledger.<recipient>
Local cache (already granted):                                (atomic per-recipient batches + receipts, Plane A & Plane B)
- SESSIONS_BUCKET key: {me}.leads.blockers                  - FORGE_CURSORS_BUCKET: blockers.<board> (v2 forge state)
Evaluates in v1:                                            Emits (already granted):
1. Cross-board wait cycles (ants-9l7)                       - subject::inbox_from(&UserId::keeper())
2. Unserved workers reporting health (ants-mr9/mdu)         Evaluates in v2 (v1: NotApplicable if no forge,
3. Overdue wakes (ants-q5y / ants-ps0)                        else Unknown/disabled until hub-o6r/hub-2f6):
                                                            4. Idle eligible PRs > 10m (awaits hub-o6r/hub-ooe)
                                                            5. Recurring CI failures (awaits hub-2f6)
                                                            Routes ONLY via visible board/task ownership -> chain().
```

### Why this split holds cleanly

- **Zero forge leakage to user credentials.** `Permissions::for_user()` (`crates/ants-proto/src/permissions/user.rs`)
  has no forge bucket or stream access. Keeping Cases 4 and 5 in `keeper/forge/blockers.rs` preserves that boundary
  today in `ants signer` and transfers cleanly to standalone `ants keeper` under `ants-qg9.9`
  ([accounts.md](accounts.md)).
- **Zero colony ACL expansion to keeper in v1.** `Permissions::for_task_keeper()`
  (`crates/ants-proto/src/permissions/services.rs`) reads single `COLONY_BUCKET` entries by exact key, for the
  `dispatch` of reviewers (ants-6h6). It can neither watch the bucket nor write to it. Running Plane A in lead
  daemons keeps v1 ACL-neutral. Post-`ants-qg9.9`, Plane A may optionally centralize in `ants keeper` by granting it
  read-only access to all of `COLONY_BUCKET` without changing the shared evidence schema or detector logic.
- **Shared server-clock helper.** Extract `server_now(js, stream_name)` from
  `crates/ants-daemon/src/tasks/keeper/forge/state.rs:197-209`:
  - Plane A queries `$JS.API.STREAM.INFO.KV_ants_tasks` (already granted at `permissions/user.rs:304`).
  - Plane B queries `$JS.API.STREAM.INFO.KV_ants_forge_state` (already granted at `permissions/services.rs:279`).
  - Both share the `Clock` per-pass cache pattern (`keeper/forge/waits.rs:172-191`) so one evaluation pass makes at most
    one `STREAM.INFO` request.

---

## Shared evidence model (`ants-proto` / `ants-client`)

Define pure, serialization-stable types in `ants-proto` (wire/stored records) and pure derivation functions in
`ants-client` (no tokio/async-nats; `wasm32-unknown-unknown`-clean) so `leads`, `keeper`, CLI, `ants chat`, MCP
(`task show`/`why`), and `ants doctor` share one canonical representation:

```rust
pub enum BlockerKind {
    WaitCycle,               // v1 active (Plane A)
    UnservedWorker,          // v1 active (Plane A)
    OverdueWake,             // v1 active (Plane A)
    IdleEligiblePullRequest, // v1: NotApplicable (no forge) or Unknown(UnsupportedContract); v2 active (Plane B)
    RecurringCiFailure,      // v1: NotApplicable (no forge) or Unknown(UnsupportedContract); v2 active (Plane B)
}

pub enum UnknownReason {
    SourceReadFailed,
    ClockUnavailable,
    StaleMetadata,
    UnsupportedContract,
    TruncatedCoverage,
    MissingWakeEvidence,
    MissingAttribution,
    VisibilityChanged,
}

pub enum BlockerStatus {
    Active,
    NotApplicable, // e.g., forge-only Cases 4-5 on a colony with no forge source (ants-lxj); omitted from UI/digests
    Unknown { reason: UnknownReason, detail: String },
    Resolved { resolved_at: DateTime<Utc>, resolution: String },
}

pub struct BlockerEvidence {
    pub incident_id: String,               // Deterministic canonical correlation ID: "<kind>:<canonical_key>"
    pub episode_id: String,                // Shared hash of the incident and its causal source, stable across observation times
    pub kind: BlockerKind,
    pub status: BlockerStatus,
    pub task: Option<TaskId>,              // Primary affected task on recipient's board
    pub related_tasks: Vec<TaskId>,        // Ordered chain for WaitCycle, or affected tasks (max 10)
    pub pull_request: Option<PullEvidence>,// { url, head: Option<String>, state: Option<String> }
    pub owner: OwnerAttribution,           // { board, team, assignee, attempt_ant, responsible_lead, chain }
    pub fence: Option<u64>,                // Live attempt fence when applicable
    pub head: Option<String>,              // Exact commit SHA when PR/review/forge-bound
    pub cause_code: String,                // Stable machine-readable sub-cause
    pub cause: String,                     // Bounded (<= 240 chars), single-line, redacted explanation
    pub timestamps: SourceTimestamps,      // Authoritative timestamps + server_now + clock provenance
    pub elapsed_secs: Option<u64>,         // Strictly (server_now - event_at); None while Unknown
    pub visibility: VisibilityScope,       // { board, team, untrusted_origin, cross_board_redacted }
    pub evidence_links: Vec<EvidenceLink>, // Bounded (max 5): task/thread/wake/PR/run references
    pub next_safe_action: String,          // Concrete action within recipient's authority (<= 200 chars)
}
```

### Visibility, untrusted data, and redaction rules

1. **Untrusted task text.** Reuse `leads::heading` (`crates/ants-daemon/src/tasks/leads.rs:422-428`): when
   `task.untrusted == true`, never embed its title or body in evidence summaries or digests; point to `task show` as
   data.
2. **External string scrubbing and bounds.** Run `Redactor` + `fit()` (`keeper/forge/waits.rs:43,210,578-586`) on every
   free-form field (`cause`, PR/check text, summaries), strip control characters and newlines, and mark any quoted
   external text as untrusted data. Enforce hard bounds: `evidence_links.len() <= 5`, `related_tasks.len() <= 10`,
   `cause <= 240` chars, `next_safe_action <= 200` chars. Never include raw CI logs or private ant settings.
3. **Cross-board redaction.** When a `WaitCycle` spans boards, a recipient lead sees full headings for boards in its
   own `leads::chain()` and minimal redacted descriptors (`<task_id> (board <prefix>, state <state>)`) for peer boards
   outside its chain (`cross_board_redacted: true`).
4. **Boards with no lead.** Per [docs/spec/tasks.md](../spec/tasks.md#boards) and
   `crates/ants-daemon/src/tasks/leads.rs:315-316`, a board with no lead on its team or any ancestor team
   (`leads::chain(&directory, &board.team).is_empty()`) gets no clocks, stalls, blocker alerts, digests, or owner
   notices (neither from Plane A nor Plane B). `ants doctor` already warns of boards without a lead, and on-demand CLI
   views (`ants board show`, `ants board blockers`, `ants doctor`) still display active blockers on that board for
   operators.
5. **Delivery-time visibility re-check.** Immediately before delivering a digest wake to a lead or a `Tell` notice to a
   board owner, re-verify `TeamDirectory` and `Board` (`leads::chain(&directory, &board.team)` and `board.owner`). If
   the board lost its lead or moved out of scope, drop delivery (`Unknown { VisibilityChanged }`).

---

## Per-case detector specification

### Case 1 (v1 active, Plane A): Wait cycles across boards (`WaitCycle`)

- **Shared detector (`ants-9l7`).** Consumes `ants-9l7`'s pure cycle finder in `ants-proto` (extending
  `TaskSet::check_write` / `TaskSet::cycle_through` at `crates/ants-proto/src/tasks/ready.rs:178-231` to traverse
  `blocks`, `parent-child`, live `WaitKind::Task`, `WaitKind::Review`, and result `WaitKind::PullRequest` edges across
  boards). Zero duplicate cycle logic in `leads.rs` or `doctor`.
- **Inputs.** All readable boards from `BOARDS_BUCKET`, all non-closed tasks across all readable boards from
  `TASKS_BUCKET` (`DirectKv::lasts(">")` already permitted by `permissions/user.rs:265`, filtered to
  `!task.state.is_closed()` in memory to keep RSS bounded), `TEAMS_BUCKET`, and NATS `server_now`.
  - **Partial-read rule:** Track both failed board reads and non-empty `BoardTasks::unreadable` (`ants-client/src/tasks.rs:36-41`;
    previously discarded at `leads/follow.rs:79`). If any board fails to read or reports unreadable task records, do not
    infer missing edges and do not clear active cycle incidents touching that board; record
    `Unknown { SourceReadFailed }`.
- **Predicate & canonicalization.** The evidence slice uses the same traversal as `TaskSet::wait_cycles()`, retaining
  the exact edges that closed the path. If a dependency and a wait name the same target, attribute the selected edge.
  For evidence, rotate the path and its edges together so the lexicographically smallest task ID string comes first
  (`sq-a.10` precedes `sq-a.2`). `TaskSet::wait_cycles()` retains `TaskId` order for the keeper's repair notes
  (`sq-a.2` precedes `sq-a.10`), so repair recognizes the previously stored root and note text.
  The incident ID has the form `wait_cycle:<t0>-><t1>->...->t0`. Derive `episode_id` from the
  first 16 hex digits of SHA-256 over the JSON encoding of
  `(incident_id, sorted [(src, dst, edge_kind, edge_at_us, src_revision, dst_revision)])`.
  Sort by the task ID strings and then the remaining tuple fields. Use the revisions of the source records that
  established each side of the edge. Those revisions distinguish a restored edge even when both episodes share a
  timestamp, and stay stable across unrelated edits and observation times.
- **Source coverage.** Read the participating histories against their task snapshot revisions. The history reader
  for evidence reports the first unreadable record even if an earlier record failed replay. If either endpoint
  lacks a matching replay from creation, keep the canonical path with unknown evidence and assign no episode ID.
  A visible path with unknown evidence does not clear an earlier episode or qualify for delivery.
- **Evidence.**
  - `task`: first task in canonical cycle order belonging to the recipient lead's board.
  - The full ordered cycle chain `[t0, ..., t0]` remains in the evidence. Digest display includes up to ten related
    tasks in canonical order and at most 240 characters of cause text. Each rendered line stays within 1,024 UTF-8 bytes.
  - `pull_request` / `head`: populated when a result-PR or review wait edge participates in the cycle.
  - `fence`: live attempt fence of `task`, if active/waiting.
  - Each edge carries its kind and the source revision on each endpoint. Attribute dependencies to the task that
    declares them, parent-child edges to the child, and waits to their live fence and matching target. For a result
    PR the target must still name that unlanded result. A review wait uses the child’s current review round.
  - Each edge starts at the later event that made either endpoint satisfy the current edge, including a reopen that
    restored the edge. A wait is anchored by its registration (`Wait.set_at`), and changes to the result or review
    can establish its other endpoint later. `timestamps.event_at` is the latest participating edge timestamp.
  - `next_safe_action`: `ants-9l7`'s concrete break instruction on the recipient's board (e.g., removing a redundant
    dependency or breaking a circular task wait); never clearing review gates.
- **Cross-board routing & delivery scoping (including leadless boards).** Keep the evidence `incident_id` canonical for correlation
  across CLI, `ants board blockers`, and `ants doctor`, while scoping delivery state and owner notice IDs per
  `(board, tier, recipient)` route (see [Persisted state](#persisted-state-across-restarts-zero-new-acls) and
  [Unified delivery protocol](#unified-delivery-protocol-deduplication-replacement-overflow-resolution-and-reopen)).
  Derive the bounded delivery key with `BlockerReceiptKey::for_wait_cycle` from the full canonical evidence ID.
  Every participating board that has a lead
  (`!chain.is_empty()`) alerts its own primary lead (`chain[0]`); if unacted on after `escalate_after`, each board's
  route climbs independently to shared ancestor leads (e.g., team `colony`) and then to that board's own `board.owner`
  so distinct board owners never collide on `Nats-Msg-Id` or local `sent_tells`.
  - When a cycle touches a board with **no lead** (`chain.is_empty()`), that leadless board receives **no** digest or
    owner notice. Every other participating board that *does* have a lead still detects the full cycle and alerts its
    own lead; the leadless board's tasks appear under normal cross-board redaction with an explicit note in `cause` /
    `next_safe_action` that the peer board has no lead (so breaking an edge on that peer board requires its human owner
    or an admin, while the alerted lead can break any edge on its own board).
  - If **every** board in a cycle has no lead, no daemon emits an alert; `ants doctor` and `ants board blockers` report
    both the cycle and the missing board leads on demand.
- **Resolution & reopen.** Resolves only when a fresh complete snapshot no longer contains the canonical evidence
  path. Reopening a task or removing and re-adding an edge opens a new `episode_id` if the same path is
  restored. The evidence slice is read-only. Digest and notice delivery require the keeper batch protocol below.

### Case 2 (v1 active, Plane A): Unserved workers reporting health (`UnservedWorker`)

- **Inputs.** `COLONY_BUCKET` snapshot, `TASK_QUEUE_BUCKET` per-holder `QueueSnapshot` (`entries` + `failed_holders`),
  `TASKS_BUCKET`, `TEAMS_BUCKET`, and NATS `server_now`.
  - **Bug fixes (`leads/follow.rs:87-90`, `leads/follow.rs:106-126`).**
    1. Remove `.unwrap_or_else(|_| Vec::new())` on `COLONY_BUCKET` reads. A failed colony read transitions all
       worker-health incidents to `Unknown { SourceReadFailed }` without firing false `"served by no daemon"` alerts and
       without clearing active incidents.
    2. Replace `leads/follow.rs::entries`'s silent log-and-drop on failed `due(holder)` reads with a structured
       `QueueSnapshot { entries: Vec<TaskDue>, failed_holders: BTreeSet<Assignee> }` carried into `Look` /
       `ants_client::blockers`. For any holder in `failed_holders`: never imply idle state or spare capacity
       (`is_idle(holder) == false`, `at_cap(holder)` returns `Unknown`, never "below cap"), never clear any active
       incident involving that holder (`Active -> Unknown { SourceReadFailed }`, preserving `episode_id`), and never
       emit a new alert from omitted queue rows. Unaffected readable holders in the same pass continue normal detection
       and clearance; when the failed holder recovers on a later pass, fresh affirmative evidence restores `Active`
       (zero duplicate alerts) or confirms `Resolved`.
- **Detection predicates** (using `ants_client::teams::is_live(entry, server_now)`):
  1. **`healthy_heartbeat_not_accepting`** (`ants-mr9` / `ants-mdu` / `ants-557` / `ants-c4u` failure mode):
     `is_live(entry, server_now)` is true, AND the entry reports inability to accept new work:
     - `entry.unserved.is_some()` (stamped immediately when `finish()` begins draining per `ants-mr9`), OR
     - optional typed readiness fields from `ants-mdu` report `accepting == false` (without explicit `paused` or active
       `fallback`) or drain duration exceeding the configured reload drain bound,
     AND the worker holds or is assigned ≥1 open/due task on a watched board (or is needed by a pool task unrouted past
     `ROUTE_AFTER = 5m`).
  2. **`worker_held_or_offline`** (upgraded `leads::hold_of` / `at_cap`): worker has due or held task(s) and is
     missing/stale (`!is_live`), `paused`, `signed_out` (without fallback), `limited` (`until > server_now`, without
     fallback), `failing` (without fallback), or `at_cap` (`DueReason::Ready && !is_review()`).
- **Legitimate states excluded.**
  - Normal `Activity::Working` (`handling > 0`) with no drain/cancel bound exceeded.
  - Active reload drain still within `ants-mr9`'s configured grace window (unless explicitly marked `unserved` past the
    grace window or failed teardown).
  - Active `fallback.is_some()` covering a primary hold (`leads.rs:275-279`).
  - Older daemons omitting `ants-mdu` optional fields: evaluate legacy `ColonyEntry` fields cleanly and treat extended
    readiness sub-state as `Unknown` (zero false positives during rolling upgrades).
  - Human assignees (not served by daemons).
- **Boundary with `ants-r5l` / `ants-557` / `ants-c4u`.** `ants-r5l` performs bounded reassignment of eligible
  unstarted ready tasks when a specialist is unavailable (never stealing live attempts or violating pins/traits/reviews).
  `ants-w62` detects and routes whatever remains blocked (live attempts, pinned tasks, no qualified peer, overdue
  drains) and stays strictly read-only.
- **Evidence.** `incident_id = "unserved_worker:<board>:<ant>"`, `task` (highest-priority affected task) +
  `related_tasks`, `owner`, `fence` (if live attempt), `timestamps = { event_at, heartbeat_at, server_now }`,
  `cause_code`, `next_safe_action` (e.g., `ants ant queue <ant>`, `ants task assign <id> <peer>`, or operator
  `ants restart <ant>`).
- **Resolution & reopen.** Resolves only when a fresh `COLONY_BUCKET` snapshot confirms `is_live` and accepting work
  with no hold, or fresh `TASKS_BUCKET` confirms all affected tasks moved off the worker or closed. A new `drain_since`,
  `unserved.since`, or offline interval opens a new `episode_id`.

### Case 3 (v1 active, Plane A): Overdue wakes (`OverdueWake`)

#### Zero-permission wake telemetry contract (`ants-q5y` <-> `ants-w62`)

Two existing wire invariants constrain where `ants-q5y` stores wake lifecycle timestamps (`queued_at`, `delivered_at`,
`admitted_at`, `started_at`):

1. **`MessageMark` create-if-absent withdrawal invariant.** In `crates/ants-proto/src/queue.rs:248-256`,
   `<ant>.msg.<envelope_id>` in `ATTEMPTS_BUCKET` MUST remain absent until the daemon starts handling the message, so
   `MessageMark::Started` and `MessageMark::Withdrawn` (`ants withdraw`) race cleanly on create-if-absent CAS.
   `ants-q5y` **must not** pre-create `Queued`/`Delivered`/`Admitted` records on `<ant>.msg.<envelope_id>`.
2. **`TASK_QUEUE_BUCKET` pure-projection invariant.** `TaskDue` (`crates/ants-proto/src/tasks/request.rs:240-245`) is a
   pure keeper projection of `TASKS_BUCKET`; the keeper does not observe worker JetStream delivery or harness admission.

**Contract:** `ants-q5y` persists durable wake lifecycle records under the worker's own `ATTEMPTS_BUCKET` keys using
**exact-key direct gets and writes only** (zero prefix-scan grant needed; `permissions/user.rs:334,350-351` grants
`$JS.API.DIRECT.GET.KV_ants_attempts.$KV.ants_attempts.{ant}.>` and writes under `{ant}.>`, not batched scans or
`STREAM.INFO`), and projects a bounded, self-describing `WakeTelemetry` snapshot onto its `ColonyEntry` in
`COLONY_BUCKET` (already readable and watchable by every lead daemon via `permissions/user.rs:227-230`):

- **Exact-key `ATTEMPTS_BUCKET` storage and restart recovery (`ants-proto/src/keys.rs`):**
  - Per-wake record key: `wake_record_key(ant, wake_id) = "{ant}.wake.{sha256_hex_16(wake_id)}"` (single safe NATS
    token, disjoint from `{ant}.msg.{uuid}` `MessageMark` keys and `{ant}.unserved.{uuid}`).
  - Bounded known-key index at fixed key: `wake_index_key(ant) = "{ant}.wake_index"` (holds up to
    `MAX_WAKE_RECORDS = 32` active `wake_id` strings, updated via CAS on wake add/prune).
  - **Startup & reconciliation recovery (zero prefix scans):** on startup or reconciliation, the worker:
    1. Direct-gets `{ant}.wake_index` by exact key (if present).
    2. Enumerates deterministic current `wake_id`s from all held live attempts (`due(ant)` in `TASK_QUEUE_BUCKET` +
       `TaskHistory` in `TASKS_BUCKET`, covering `start_wake_id`, `waits::wake_id`, `input`, and `remind_wake_id`;
       `wake_index` additionally retains `checks_wake_id` keys whose `since` is not stored in `TaskHistory`).
    3. Direct-gets each `{ant}.wake.{sha256_hex_16(wake_id)}` in the union by exact key.
    4. Prunes any key where `!dispatch::wake_is_current(history, fence, what)` (deletes the obsolete `{ant}.wake.*` key
       and removes it from `{ant}.wake_index`).
    5. Projects the live set — **including retained `started_at` receipts** — onto `ColonyEntry.wake_telemetry`.
- **Retained started receipts & truncation signaling on `ColonyEntry`:**
  Clearing a record at harness start would erase the only `started_at` visible to a lead, because a healthy 20-minute
  turn stays `Running` or `WaitFired` with `dispatch::wake_is_current == true` (`dispatch.rs:360-380` tests the fence
  and wait, not harness execution). A lead starting at minute 6 — or restarting across harness start — could not
  distinguish a healthy running turn from an older worker or an omitted overflow entry. Therefore each `WakeRecord`
  **stays on `ColonyEntry.wake_telemetry.wakes` with `started_at: Some(...)` for as long as the wake remains current**
  on `(task, fence)` and is pruned only once the attempt advances past that wake (`!wake_is_current`, i.e., `WaitSet`,
  `Closed`, `AttemptLost`, `AttemptReleased`, newer `fence`, or a newer current wake).

```rust
/// Maximum live wake records (unstarted + started receipts) projected onto one ColonyEntry.
pub const MAX_WAKE_RECORDS: usize = 32;

/// Bounded wake lifecycle snapshot published by a worker on its ColonyEntry.
/// Absent (None) on older daemons that do not emit wake telemetry yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeTelemetry {
    /// Schema/capability version (v1 = 1).
    pub version: u32,
    /// True when the worker's live current wakes exceeded MAX_WAKE_RECORDS and at least one
    /// current wake was omitted from `wakes`. When true, any wake absent from `wakes` MUST
    /// evaluate to Unknown { TruncatedCoverage } — never Active, never Resolved.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// Current wake records (both unstarted wakes and retained started receipts), bounded to
    /// MAX_WAKE_RECORDS entries. Sorted with unstarted records first (`started_at.is_none()`),
    /// then oldest `queued_at` / `wake_id` so unstarted wakes are never crowded out by receipts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wakes: Vec<WakeRecord>,
    /// Running threads and effective harness capacity, when the worker reports queued-wake evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<WakeQueue>,
}

pub struct WakeQueue {
    pub capacity: Option<u32>,
    pub stall_report_ms: Option<u64>,
    pub running: Vec<WakeQueueTurn>,
}

pub struct WakeQueueTurn {
    pub thread: ThreadId,
    pub wake: Option<String>,
    pub progress_at: DateTime<Utc>,
    pub held: bool,
}

/// Lifecycle state for one exact current wake on a live attempt, retained while `wake_is_current`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeRecord {
    pub task: TaskId,
    pub fence: u64,
    pub wake_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_at: Option<DateTime<Utc>>,
    /// Affirmative harness-start receipt, retained while `wake_is_current` remains true so leads
    /// starting mid-turn or restarting across start observe affirmative start/clearance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// Bounded worker-side reconciliation evidence (`ants-q5y`) for this exact (task, fence, wake_id).
    #[serde(default)]
    pub reconcile_attempts: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_at: Option<DateTime<Utc>>,
}
```

On `ColonyEntry`:
```rust
#[serde(default, skip_serializing_if = "Option::is_none")]
pub wake_telemetry: Option<WakeTelemetry>,
```

- Zero new ACLs in `Permissions::for_user()` (no `ATTEMPTS_BUCKET` prefix scan or `STREAM.INFO` grant).
- Zero impact on `MessageMark` (`{ant}.msg.{uuid}`) withdrawal CAS or `TASK_QUEUE_BUCKET` (`TaskDue`).
- Restart-safe on both sides: a restarted worker recovers `{ant}.wake.*` via `{ant}.wake_index` + held-task `wake_id`s;
  a restarted lead observes retained `started_at` receipts (or `!wake_is_current`) for affirmative clearance.
- Rolling-upgrade and overflow safe: older workers (`wake_telemetry: None`) and truncated snapshots
  (`truncated: true` with absent record) fail closed to `Unknown` with zero false alerts and zero false clearances.

#### Detection predicate and sub-classification

- **Fresh affirmative evidence required (zero false positives).** A lead alerts on `OverdueWake` **only** when every
  condition below holds on a fresh, complete pass:
  1. Fresh `TASKS_BUCKET`, `COLONY_BUCKET` (`is_live(entry, server_now)`), NATS `server_now`, and the worker's
     `due(holder)` is **not** in `QueueSnapshot.failed_holders`.
  2. `dispatch::wake_is_current(history, fence, what)` is `true` (`crates/ants-daemon/src/tasks/dispatch.rs:360-380`)
     for a live attempt's start wake, fired wait (`DueReason::WaitFired`), input wait, or `REMINDED` prompt
     (`tasks/attempts.rs:46,261-271`).
  3. `entry.wake_telemetry` is `Some(wt)` and contains an exact matching `WakeRecord` for `(task, fence, wake_id)`.
  4. `record.started_at.is_none()`.
  5. **Worker reconciliation has run:** `record.reconcile_attempts >= 1 && record.reconciled_at.is_some()` (proving
     `ants-q5y`'s single bounded worker-side reconciliation ran for this exact `(task, fence, wake_id)` without
     achieving `started_at`).
  6. `(server_now - event_at) >= threshold`, where `event_at` is `record.queued_at.unwrap_or(due.since)`:
     - Default `clocks.wake_start = 5m` for `wake_not_queued`, `wake_queued_undelivered`, and
       `wake_admitted_not_started`.
     - Default `clocks.wake_capacity = 15m` for `wake_waiting_capacity` (when `delivered_at.is_some()`,
       `admitted_at.is_none()`, and `ColonyEntry` shows normal busy slots `handling > 0`), so legitimate busy queues do
       not spam leads and healthy peer work is never cancelled.
- **Missing or truncated coverage → `Unknown` (never alerts, never clears).**
  - `entry.wake_telemetry.is_none()` (older worker) → `BlockerStatus::Unknown { reason: UnsupportedContract }`.
  - `wt.truncated == true` and `(task, fence, wake_id)` is absent from `wt.wakes` →
    `BlockerStatus::Unknown { reason: TruncatedCoverage }`.
  - `wt.truncated == false` and `(task, fence, wake_id)` is absent from `wt.wakes` (e.g., worker has not yet observed
    the due entry or published its reconciliation record) → `BlockerStatus::Unknown { reason: MissingWakeEvidence }`.
  - Holder in `QueueSnapshot.failed_holders` or worker `!is_live` → `Unknown { SourceReadFailed }` (offline/unserved
    workers unable to run `ants-q5y` reconciliation are caught by Case 2 `UnservedWorker` without Case 3 guessing).
  - In every `Unknown` case: **zero alert, zero retry, zero escalation, and zero clearance** of any previously active
    incident.
- **Sub-causes (`cause_code`, all backed by an explicit `WakeRecord` with `reconcile_attempts >= 1`):**
  - `wake_not_queued`: worker reconciled `(task, fence, wake_id)` from `due(ant)`/`TaskHistory` with `queued_at: None`
    past `clocks.wake_start`.
  - `wake_queued_undelivered`: `queued_at` present, `delivered_at` absent (cross-references Case 2 if worker unserved).
    Exclude a wake still queued or delivered but not admitted behind a progressing turn on its own attempt's thread,
    or behind a progressing turn while the worker reports a full harness cap. `WakeTelemetry.queue` reports the effective
    capacity, prompt silence limit and admitted handlers, naming each one's wake and whether the daemon holds it;
    a handler waiting for a slot or handling the wake itself is not ahead. The configured silence limit (10 min by
    default, at least 5 min) applies, held prompts do not age, and age uses the worker heartbeat's clock. A running
    thread below the cap does not excuse another thread's wake. Older workers not reporting queue evidence still use
    the queued/undelivered stage. A fresh queued-behind-progress observation does not withdraw a prior unread digest
    or forget a wake it names; absent queue evidence does not itself clear one. If other new work replaces that unread
    digest, it can report the wake again when silence returns, under a new digest id; a digest already taken up counts
    as told once.
  - `wake_waiting_capacity`: `delivered_at` present, `admitted_at` absent, worker actively handling other work;
    the queued-behind-progress exclusion below also applies here.
  - `wake_admitted_not_started`: `admitted_at` present, `started_at` absent (harness startup/checkout hung).
- **Legitimate turns, waits, and races excluded.** Healthy long-running turns (e.g., 20-minute `Running` or
  `WaitFired` turns) carry a retained `WakeRecord { started_at: Some(...) }` while `wake_is_current`, so leads starting
  or restarting mid-turn see affirmative start and never alert; armed waits before `deadline + WAIT_GRACE`
  (`DueReason::Parked`); superseded fences (`!wake_is_current`); turn-end review races reconciled by `ants-ps0`; wakes
  still awaiting `ants-q5y`'s first bounded worker reconciliation (`reconcile_attempts == 0`).
- **Evidence.** `incident_id = "overdue_wake:<task>:<fence>:<wake_id>"`, `episode_id = sha256_hex_16(incident_id,
  task_id, fence, wake_id)` (intentionally omitting `cause_code`/`sub_cause` and `queued_at_us` so stage progression
  `wake_not_queued -> wake_queued_undelivered -> wake_waiting_capacity -> wake_admitted_not_started` on the same
  `(task, fence, wake_id)` without clearance keeps the exact same `episode_id`, updates `cause_code`/`timestamps` in
  place, and never bypasses the delivery receipt), `task`, `owner`, `fence`, `pull_request` (when PR/review wait),
  `timestamps = { event_at, queued_at, delivered_at, admitted_at, started_at, reconciled_at, server_now }`,
  `evidence_links = [task, thread, wake_id]`, `next_safe_action`.
- **Resolution & reopen.** Resolves **only** on fresh affirmative evidence: a fresh `ColonyEntry.wake_telemetry` record
  for `(task, fence, wake_id)` carrying `started_at.is_some()` (retained while `wake_is_current` so a lead restarting
  across harness start still observes clearance), OR a fresh complete `TASKS_BUCKET` read confirming
  `!dispatch::wake_is_current(history, fence, what)` (`WaitSet`, `Closed`, `AttemptLost`, `AttemptReleased`, or newer
  `fence`). Absence of a `WakeRecord` while `wake_is_current` is `true` **never** clears an active incident, and stage
  progression on the same `(task, fence, wake_id)` without `started_at` **never** opens a new episode. A new wake
  (`new wake_id` or `new fence`) opens a new `episode_id` and alerts once. Strictly read-only: `ants-q5y` owns single
  bounded wake reconciliation on the worker daemon; `ants-w62` alerts only after that bound is exceeded and never
  auto-stalls a live attempt.

### Case 4 (v1: `NotApplicable` without forge / `Unknown` with forge — Plane B keeper boundary): Eligible PRs idle > 10 minutes (`IdleEligiblePullRequest`)

- **No-forge vs forge posture (`ants-lxj`).**
  - **Colony with no forge:** when `FORGE_STATE_BUCKET` does not exist or holds no `meta.<source>` announcement
    (`state.active().is_none()` on Plane B; `keeper::announcement` returning `Ok(None)` on human CLI/chat/doctor via
    already-granted `permissions/human.rs:305,308`), Cases 4 and 5 evaluate to **`BlockerStatus::NotApplicable`** and
    are **omitted** from `unknown_detectors`, digests, CLI, `ants chat`, and `ants doctor` (zero permanent noise on
    colonies without a forge). Plane A (ant credentials, no forge bucket access) evaluates Cases 1–3 only and never
    emits synthetic forge-unknown entries.
  - **Colony with an active forge in v1:** at `937a7d07`, `ForgePull` (`crates/ants-proto/src/forge.rs:413-438`) lacks
    typed arm/queue state, typed unarmed reason, continuous post-mergeability/post-signature eligibility interval on an
    exact head, author, and verified pusher. An isolated decoder replay against Anthub #147 (`8581483c`) confirmed
    missing, cancelled, and auto-arm-off display strings decode identically on `ForgePull`. An open PR with
    `blockers.is_empty()` cannot prove a continuous 10-minute unarmed eligible interval. When a forge announcement IS
    present (`state.active().is_some()` / `Ok(Some(_))`), this detector returns
    `BlockerStatus::Unknown { reason: UnsupportedContract }` (`"awaiting reviewed ants-proto::forge eligibility interval
    from hub-o6r/hub-ooe"`) and emits **zero alerts**. If reading `meta.<source>` fails transiently, it returns
    `BlockerStatus::Unknown { reason: SourceReadFailed }`.
- **v2 keeper-side evaluation (`crates/ants-daemon/src/tasks/keeper/forge/blockers.rs`).**
  - Runs inside `Engine::pass` (`keeper/forge/waits.rs:237-261`) under `Permissions::for_task_keeper()`, reusing
    `Engine.kv`, `Engine.state`, `Clock`, `Redactor`, `FORGE_STATE_BUCKET` watch, `keeper.forge_wake`, and `TICK`.
  - **Fail-closed gates (any failure → `Unknown`, never alert, never clear):**
    1. Active source match (`state.active()` → `pull.source == source`, `pull.check(...)` valid).
    2. Fresh `meta.<source>` with age in `[0, 5m)` by the NATS server clock, and applicable coverage as specified in
       [forge-waits.md](forge-waits.md).
    3. Exact head binding: typed `eligible_since` / unarmed episode binds to `pull.head`; head change resets the episode.
    4. Continuous eligible and unarmed duration strictly over ten minutes of covered NATS time. At exactly 600
       seconds, do not alert. Bound elapsed time by `meta.covered` and, for a foreign repository, also by
       `meta.boards_covered` ([forge-waits.md](forge-waits.md)). Never count time past coverage or use forge-local
       `pull.at`.
    5. Route through a visible, non-closed task outside triage in the keeper's `View`. Its current
       `Task::unlanded_result()` must link the pull request through `Link::PullRequest` on the active forge origin.
       The forge's `pull.task` field alone supplies no board attribution. Use the linked task's `Board` and
       `leads::chain(&directory, &board.team)`. With no such task, attribution stays `Unknown`. If the matched board
       has no lead (`chain.is_empty()`), emit no alert or notice ([docs/spec/tasks.md](../spec/tasks.md#boards)).
  - **Persistence & delivery.** Persisted in `FORGE_CURSORS_BUCKET` under key `blockers.<board>` (disjoint from
    `event.source` keys because `forge::is_source` at `ants-proto/src/forge.rs:58-78` forbids `.`; zero new ACLs).
    Delivered to the responsible board lead via `subject::inbox_from(&UserId::keeper())`
    (`permissions/services.rs:258,278`) on `digest-<lead>` with `Redactor`/`fit` scrubbing. Strictly read-only (zero
    permission to arm, approve, merge, or relax gates).

### Case 5 (v1: `NotApplicable` without forge / `Unknown` with forge — Plane B keeper boundary): Recurring CI failures outside a change (`RecurringCiFailure`)

- **No-forge vs forge posture (`ants-lxj`).** Shares Case 4's exact colony-forge detection: on a colony with no forge
  source (`FORGE_STATE_BUCKET` absent or no `meta.<source>`), returns `BlockerStatus::NotApplicable` and shows nothing.
  When an active forge announcement IS present in v1: at `937a7d07`, `ForgeRun`
  (`crates/ants-proto/src/forge.rs:502-526`) holds only aggregate `state`, `name`, `sha`, `runner`, `summary`, and
  `log_tail`. Aggregate runs, retries, and reused build trees cannot prove independent per-test recurrence outside a
  PR's diff (`hub-2f6`). This detector returns `BlockerStatus::Unknown { reason: UnsupportedContract }` (`"awaiting
  reviewed ants-proto::forge independent per-test failure samples from hub-2f6"`) and emits **zero alerts**.
- **v2 keeper-side evaluation.** Shares `keeper/forge/blockers.rs` inside `Engine::pass` under
  `Permissions::for_task_keeper()`, enforcing the same fail-closed gates (active source, `FRESH < 5m` by server clock,
  `covers`, distinct independent commits/PRs — never retries of one SHA or reused build tree — visible board/task
  routing via `View` + non-empty `leads::chain`, `Redactor`/`fit` scrubbing, `FORGE_CURSORS_BUCKET` persistence, zero
  auto-retry or gate bypass).

---

## Event-driven execution, persistence, lifecycle, and load bounds

### Event-driven triggers with bounded periodic reconciliation

- **Plane A (`crates/ants-daemon/src/tasks/leads/follow.rs`).**
  - **Lead-gated watches.** Only open ordered-consumer watches when
    `directory.teams.iter().any(|t| t.lead.as_ref() == Some(self.me))`. Non-lead ants open zero extra consumers and keep
    reading only the team directory.
  - When `self.me` is a lead, replace `tokio::time::sleep(self.tick)` (`leads/follow.rs:55-60`) with `tokio::select!`
    over:
    1. `TASK_QUEUE_BUCKET` ordered consumer (`>`) — due/fired/parked transitions.
    2. `TASKS_BUCKET` ordered consumer (`>`) — dependency/wait/state transitions across boards.
    3. `COLONY_BUCKET` ordered consumer (`>`) — worker heartbeat, readiness, drain, and `wake_telemetry` updates.
    4. Periodic reconciliation timer `TICK = 60s` (`leads.rs:42`) for clock thresholds (`wake_start`, `wake_capacity`,
       `Clocks::overdue`, `escalate_after`).
  - **Consumer ceiling.** Add `Object::Tasks` to `hub::Object::watched()` (`crates/ants-daemon/src/hub.rs:221-223`) so
    new hubs configure `KV_ants_tasks` with `max_consumers: MAX_CONSUMERS` (10,000); existing hubs already support 1,000
    consumers, well above colony lead count.
  - **Burst coalescing and load bounding.** Watches act strictly as wake signals (matching
    `keeper/forge/waits.rs:213-227`): drain queued watch notifications and coalesce behind a `DEBOUNCE = 2s` window
    before executing one batched direct-get pass. Run one immediate reconciliation pass on startup and after any watch
    reconnect. Retain `MAX_LISTED = 20` (`leads.rs:52`) and `OwnWakes::has_room()` (`leads/follow.rs:148`).
- **Plane B (`keeper/forge/waits.rs`).** Already event-driven on `FORGE_STATE_BUCKET` watch + `keeper.forge_wake` +
  `TICK` + `PASSES` cap (`waits.rs:215-231`).

### Persisted state across restarts (zero new ACLs)

Delivery history **never** relies on incident age, `SESSIONS_BUCKET` TTL survival, or per-route post-send writes. Age
proves no delivery, finite `OwnWakes` marks (`WAKE_DEDUP = 7d`, `provider/wake.rs:237-267`) cannot prove consumption,
and non-atomic per-route receipt writes can leave partial commits on crash. `first_alerted_at` is derived **only** from
an actual stored delivery receipt (`None` until delivery is committed).

- **Authoritative keeper-owned durable delivery ledger (`FORGE_CURSORS_BUCKET`, key `blocker_ledger.<recipient>`, zero
  new ACLs).**
  - **Storage & single-key atomicity.** `FORGE_CURSORS_BUCKET` is in `hub::Object::ALL` (`hub.rs:97`, created by `ants
    init` on every colony, forge or no forge), file-backed and **never expires** (`lasting_config`, `max_age:
    Duration::ZERO` at `hub/configs.rs:46-48,130-138`), and already readable/writable by the task keeper under
    `Permissions::for_task_keeper()` (`permissions/services.rs:275-276`: `$JS.API.DIRECT.GET.KV_ants_forge_cursors.>`
    and `subject::kv_all(FORGE_CURSORS_BUCKET)`), while inaccessible to user/ant credentials. Storing one atomic
    `BlockerRecipientLedger` per recipient under key `blocker_ledger.<recipient>` (2-token dotted key, disjoint from
    single-token forge cursor keys `&event.source` at `keeper/forge.rs:320,385`) guarantees that **every multi-route
    batch preparation and multi-route receipt commit executes in one atomic CAS write** — making partial `{A}`-without-`B`
    writes impossible even across multiple boards:
    ```rust
    pub struct BlockerReceiptKey {
        pub board: BoardPrefix,
        pub recipient: UserId,       // lead ant (LeadDigest) or board.owner (OwnerTell)
        pub tier: usize,             // 0..chain.len() for leads; chain.len() for owner Tell
        pub incident_id: String,     // bounded delivery ID
        pub episode_id: String,      // stable source-derived episode anchor
    }

    pub struct DeliveryReceipt {
        pub key: BlockerReceiptKey,
        pub first_alerted_at: DateTime<Utc>, // ACTUAL NATS server_now when settled/committed — NEVER fabricated
        pub channel: DeliveryChannel,        // LeadDigest | OwnerTell
        pub batch_or_tell_id: String,        // immutable batch_id or scoped Tell UUID
        pub resolved_at: Option<DateTime<Utc>>,
    }

    pub enum BatchState {
        /// Frozen before OwnWakes publish; crash here NEVER suppresses the first alert.
        Prepared,
        /// Published via OwnWakes; unconsumed, eligible for replacement via expected_active CAS.
        Dispatched { message_id: Uuid, dispatched_at: DateTime<Utc> },
        /// Accepted by receiver intake (`TakeBlockerBatch`), bound to the winning `owner_message_id`
        /// (`envelope.id` generated by `OwnWakes` at `provider/wake.rs:249,339`). Serialized against
        /// replacement (`PrepareBlockerBatch` refused) and recoverable until `SettleBlockerBatch` or
        /// `AbandonBlockerBatch`. No `DeliveryReceipt` is written until `SettleBlockerBatch`.
        Accepted { owner_message_id: Uuid, accepted_at: DateTime<Utc> },
    }

    pub struct BatchItem {
        pub key: BlockerReceiptKey,
        pub line: String,            // Bounded redacted digest line for this route
    }

    pub struct PendingDigestBatch {
        pub batch_id: String,        // Immutable wake_id: "blocker-batch:<lead>:<uuid_v7>" (`Envelope::wake_id()`)
        pub created_at: DateTime<Utc>,
        pub state: BatchState,
        pub items: Vec<BatchItem>,   // Immutable slice (1..=MAX_LISTED = 20): ONLY represented routes!
        pub overflow_count: usize,   // Unrepresented active routes queued for subsequent batches
        pub replaces: Option<String>,// Prior Dispatched batch_id being replaced, if any
    }

    pub struct BlockerRecipientLedger {
        pub receipts: BTreeMap<BlockerReceiptKey, DeliveryReceipt>, // Unresolved never expire; resolved FIFO <= 256
        pub active_batch: Option<PendingDigestBatch>,               // At most one in-flight batch (Prepared|Dispatched|Accepted)
        pub pending_tells: BTreeMap<BlockerReceiptKey, PendingTell>,// In-flight single-route OwnerTell intents
    }
    ```
  - **Wait-cycle delivery ID.** `BlockerReceiptKey::for_wait_cycle` preserves a canonical incident ID of at most 256
    UTF-8 bytes. For a longer ID it uses `wait_cycle_sha256:<64 lowercase hex digits>`, the SHA-256 of the exact
    canonical ID bytes including the `wait_cycle:` prefix. Prepare, deduplication, settlement, resolution and owner
    escalation use the same bounded key. The full canonical path and the episode hash inputs remain in evidence.
  - **Retention & size bound.** Unresolved receipts (`resolved_at.is_none()`) **never expire**, surviving arbitrarily
    long outages (40d, 180d+) and `SESSIONS_BUCKET` resets. Once fresh affirmative clearance records `resolved_at`,
    resolved entries prune oldest first past `MAX_RESOLVED_RECEIPTS = 256` per recipient key or to fit a new batch
    and its reserved space within the serialized limit. Ledgers never touch `TASKS_BUCKET`
    or `TASK_QUEUE_BUCKET`.
  - **Keeper RPC over existing `subject::taskadm` / `subject::taskadm_human` (`permissions/user.rs:66`, `permissions/human.rs:112`, `permissions/services.rs:270,284-285`).**
    Extend `TaskOp` / `TaskOutcome` (`crates/ants-proto/src/tasks/request.rs`) with additive ops (`fence: None`,
    `last: None`, `!webhook`; `TaskRequest::board()` remains `Create`/`Change`-only):
    1. `TaskOp::ReadBlockerLedger { boards: Vec<BoardPrefix> }` → `TaskOutcome::BlockerLedger { ledger, owner_ledgers }`:
       keeper checks `request.check_subject` (`subject::taskadm(ant)` for ants, `subject::taskadm_human(human)` for
       humans; webhooks refused) and `1 <= boards.len() <= 256`:
       - **Ant (lead) caller:** verifies `leads::chain(&directory, &board.team).contains(&request.by)` for each
         requested board (refusing missing or unauthorized boards with `TaskRefusal::NotAllowed`), returns the part of
         `blocker_ledger.<request.by>` visible on `boards`, and populates `owner_ledgers` with each distinct
         `board.owner`'s `OwnerTell` receipts and in-flight `pending_tells` filtered strictly to those requested boards.
       - **Human (board owner) caller:** verifies `board.owner == request.by` for each requested board (refusing missing
         or unowned boards with `TaskRefusal::NotAllowed`), reads `blocker_ledger.<request.by>` alone, filters
         `ledger.receipts` strictly to `channel == OwnerTell && key.recipient == request.by && boards.contains(&key.board)`,
         clears `active_batch = None` and `pending_tells = []`, and returns `owner_ledgers = []` (see
         [Owner-tier escalation and human-scoped read](#owner-tier-escalation-and-human-scoped-read-ants-h0p)).
    2. `TaskOp::PrepareBlockerBatch { expected_generation, expected_active, batch: BlockerBatchDraft }` →
       `TaskOutcome::BatchPrepared { batch }` | `TaskOutcome::LedgerChanged`: keeper verifies `request.check_subject`,
       checks `1 <= batch.items.len() <= MAX_LISTED` (`20`), verifies every item's route is authorized for `request.by`
       at `route.tier == mine` and not yet in `ledger.receipts`, verifies `ledger.active_batch` matches
       `expected_active` at `expected_generation`. It refuses replacement of an accepted batch with `LedgerChanged`
       until its retention elapses. A Prepared batch can be replaced once its retention elapses or all its routes
       lose authority. The keeper writes a replacement as `Prepared` via CAS.
    3. `TaskOp::MarkBatchDispatched { batch_id, message_id }` records the published envelope and transitions matching
       `Prepared` to `Dispatched { message_id, dispatched_at: server_now }` via CAS. A dispatched or accepted batch
       with the same envelope is unchanged. A missing or replaced batch or a stale envelope returns `BatchSuperseded`.
    4. `TaskOp::TakeBlockerBatch { batch_id: String, message_id: Uuid }` →
       `TaskOutcome::BatchAccepted { items: Vec<BatchItem>, prompt_text: String }` | `TaskOutcome::BatchSuperseded`:
       called by the **receiver daemon** after `delivery/attempts.rs::take_up` (`attempts.rs:134-145`) and **before**
       starting the harness turn, passing ONLY `batch_id` (from `Envelope::wake_id()` at `provider/wake.rs:336`, zero
       new `Envelope` fields) and `message_id` (`envelope.id`, generated by `OwnWakes` at `provider/wake.rs:249,339`).
       The keeper — never the receiver — supplies authoritative membership and prompt text:
       - If `ledger.active_batch` does not match `batch_id` (already superseded by `B2` or already settled) → returns
         `BatchSuperseded` (receiver skips turn and acks JetStream).
       - For a `Prepared` batch or a `Dispatched` batch with the same envelope, the keeper rechecks board-lead
         authority (`leads::chain(&directory, &board.team)`) for each item and drops any route whose board
         lost lead/visibility (if none remain, clears `active_batch` with zero receipts and returns `BatchSuperseded`),
         atomically transitions `active_batch` to `BatchState::Accepted { owner_message_id: message_id, accepted_at:
         server_now }` via CAS (writing **zero** `DeliveryReceipt`s yet!), and returns `BatchAccepted` with the keeper's
         authoritative `items` and deterministically assembled `prompt_text`.
       - If `active_batch.state` is `Accepted { owner_message_id, .. }`:
         - When `owner_message_id == message_id` (retry after lost `TakeBlockerBatch` RPC reply, crash before turn, or
           pre-prompt hold retry via `daemon/handling.rs:127-164`): keeper **rechecks board-lead authority** before
           replay, trims any newly unauthorized routes (returning `BatchSuperseded` and clearing `active_batch` if none
           remain), and returns `BatchAccepted` with the exact authoritative `items` and `prompt_text` so the turn runs!
         - When `owner_message_id != message_id` (a second/stale transport copy, even past `WAKE_DEDUP = 7d`): returns
           `BatchSuperseded` (receiver skips turn and acks JetStream).
    5. `TaskOp::SettleBlockerBatch { batch_id: String, message_id: Uuid }`: called by the receiver daemon **after** the
       lead's harness turn completes and **before** acking the JetStream message (`AGENTS.md`: ack only after effects
       are stored). In **one single atomic CAS** on `blocker_ledger.<request.by>`, if `active_batch` matches
       `batch_id` and `Accepted { owner_message_id: message_id, .. }`, the keeper inserts `DeliveryReceipt`
       (`first_alerted_at = server_now`) for every accepted item in `active_batch.items` and clears
       `ledger.active_batch = None`. Idempotent: if already settled (e.g., retry of lost `SettleBlockerBatch` reply),
       returns `LedgerUpdated` on replay of the most recent settlement without duplicating receipts.
    6. `TaskOp::AbandonBlockerBatch { batch_id: String, message_id: Uuid }`: called on terminal non-delivery
       (`handling.rs:128` `Taken::Withdrawn` by human or `handling.rs:180` `self.bury` dead-letter). Clears the exact
       batch ID. The authenticated receiver may abandon a Prepared batch before the dispatch mark. A Dispatched or
       Accepted batch requires its matching envelope ID. Abandonment writes no receipts, so still-active routes replan
       on the next pass.
    7. `TaskOp::ResolveBlockerReceipt { key: BlockerReceiptKey }`: ant-only; authorized to any lead in
       `leads::chain(&directory, &board.team)` (non-empty chain). Dispatches by recipient ownership and receipt channel
       (never by whether `key.recipient` is still on `chain`):
       - If `key.recipient == board.owner`: sweeps stale `OwnerTell` receipts/`pending_tells` for boards that human no
         longer owns, matches any unresolved `OwnerTell` receipt on `blocker_ledger.<board.owner>` by
         `(board, recipient, incident_id, episode_id)` (invariant to `chain.len()` changes), stamps `resolved_at =
         Some(server_now)`, clears `line = None`, and removes any matching uncommitted `PendingOwnerTell`.
       - For any other recipient (`key.recipient != board.owner`): resolves any unresolved `LeadDigest` receipt matching
         exact `key` (`resolved_at = Some(server_now)`, even if that lead has since left `chain`), and drops any stale
         `OwnerTell` receipts/`pending_tells` for `key.board` on `blocker_ledger.<key.recipient>`.
       Prunes resolved receipts oldest-first past `MAX_RESOLVED_RECEIPTS = 256`.
    8. `TaskOp::PrepareOwnerTell { key, tell_id, line, task }` / `TaskOp::CommitOwnerTell { key, tell_id }`: ant-only
       single-route `OwnerTell` intent and receipt commit on `blocker_ledger.<board.owner>` (`key.tier == chain.len()`,
       `!chain.is_empty()`, authorized to leads on `board`'s chain; see
       [Owner-tier escalation and human-scoped read](#owner-tier-escalation-and-human-scoped-read-ants-h0p)).
  - **Fail-closed on ledger read errors.** If `ReadBlockerLedger` fails on startup or any pass, treat delivery state for
    affected boards as `Unknown { SourceReadFailed }` (emit zero digest wakes and zero `Tell`s; retry on the next pass).

- **Local operational cache (`SESSIONS_BUCKET`, key `{me}.leads.blockers`, unchanged ACLs).** File-backed,
  `RETENTION = 30d` max age (`bus.rs:40`, `hub/configs.rs:119-127`), read/write already granted by
  `permissions/user.rs:333,341-342`. Stores `LeadIncidentStore` (`first_detected_at`, `Unknown` state, local
  `ResolvedTombstone` metrics, and `refreshed_at` renewed every `STORE_REFRESH_INTERVAL = 7d` via CAS while live, <= 1
  write per 7d, zero per-tick writes). Expiry or reset of `{me}.leads.blockers` never causes duplicate alerts or
  fabricated `first_alerted_at`: authoritative batches and delivery receipts live in keeper-owned
  `blocker_ledger.<recipient>`.

- **Shared source-derived, stage-invariant `episode_id` anchors.** Every lead daemon — primary or shared ancestor,
  observing at different times — computes the exact same `episode_id` purely from authoritative source records (never
  local `first_detected_at`), and stage progression without affirmative clearance never changes `episode_id`:
  - Case 1 (`WaitCycle`): `sha256_hex_16(incident_id, sorted [(src, dst, edge_kind, edge_at_us, src_revision, dst_revision)])`.
  - Case 2 (`UnservedWorker`): `sha256_hex_16(incident_id, ant, outage_anchor_us)` — **omits `sub_cause`** (`outage_anchor_us`
    is `unserved.since` / `drain_since`, or earliest blocked `TaskDue.since` when already offline); if a live draining
    worker transitions to offline/held (`healthy_heartbeat_not_accepting -> worker_held_or_offline`) without fresh
    affirmative recovery (`is_live && accepting && !held`), the open episode keeps its `episode_id` and updates
    `cause_code` in place.
  - Case 3 (`OverdueWake`): `sha256_hex_16(incident_id, task_id, fence, wake_id)` — **omits `sub_cause` and
    `queued_at_us`** so stage progression (`wake_not_queued -> wake_queued_undelivered -> wake_waiting_capacity ->
    wake_admitted_not_started`) on the same `(task, fence, wake_id)` never changes `episode_id` or bypasses its receipt.
  - Cases 4–5 (v2 forge): `sha256_hex_16(incident_id, forge_source, repo, pr_or_check, head_or_sig,
    eligible_episode_or_first_commit)` (additional failing commits in an unresolved recurring outage keep the same
    episode until a fresh green pass clears it).

- **Plane B (`FORGE_CURSORS_BUCKET`, key `blockers.<board>`, v2).** File-backed, never expires (`hub/configs.rs:46-48`),
  read/write already granted by `permissions/services.rs:275-276`, sharing the same `blocker_ledger.<recipient>`
  delivery protocol directly in the keeper.

### Keeper RPC implementation

The lead-digest slice implements the seven digest operations on the existing ant task-admin subject. The same keeper
handles requests on the signer and on an uncredentialed local bus. The wire types distinguish a caller's
`BlockerBatchDraft` (ordered items and overflow count) from the keeper's `PendingBlockerBatch` (ID, timestamps,
replacement ID, state and membership). The ledger generation advances on every prepare. Prepare names the observed
generation and active ID, so a stale prepare cannot recreate a batch after settlement or withdrawal. The keeper
generates the batch ID and remembers the prepare request for reply recovery. Read scopes receipts and visible items to
the requested currently led boards. It includes the active batch's metadata even when none of its items appear in the
view. Owner-tier escalation and human-scoped reads build directly on this same single-key CAS ledger below.

The keeper takes up to 256 boards per read, 20 distinct routes per batch, 256 visible ASCII bytes per incident or episode
ID, and 1,024 UTF-8 bytes per single-line item. It redacts common credential patterns and rejects control characters.
Overflow is at most 1,000,000 and requires a full batch. Each serialized recipient record is limited to 256 KiB.
Preparation reserves space for intake, settlement and receipt resolution. When more room is needed, the keeper prunes
the oldest resolved receipts in the same write that prepares the batch. If the batch and its reserve still exceed the
limit, the keeper refuses preparation and leaves the ledger intact. Current leads can resolve receipts on their boards.
Resolution also prunes the oldest resolved receipts above the 256-receipt cap.

Take checks the live lead chain on every call, including retries of an identical RPC. It stores the envelope ID and
returns the retained ordered items and prompt. When a route loses authority, Take drops it and the overflow count, which
cannot be rechecked per route. If publication completes before the dispatch mark, the receiver can Take the Prepared
batch and bind its envelope, or abandon the exact batch on terminal non-delivery. A later dispatch mark for that
abandoned batch is superseded. Once marked or accepted, the exact envelope is required for withdrawal or abandonment.
After intake, only the owning envelope can settle it. Settlement stores every represented receipt
at the server time of settlement. The accepted timestamp records intake time.

Delivery integration must pass the real `Envelope.id` after normal delivery admission, use the keeper's prompt, and
report terminal withdrawal or failure through Abandon. The daemon must recover both stored-reply and no-reply
completion, retry settlement on failure, and wait for settlement before acknowledging JetStream. At `origin/main`
`62f5b5e3`, the inbox consumer (`#230`) has landed while the lead-digest alert sender integration in `leads/follow.rs`
is still planned, so nothing on `main` writes `blocker_ledger.*` records yet.

### Owner-tier escalation and human-scoped read (`ants-h0p`)

Baseline `origin/main` at `62f5b5e3` (`#220`, `#230`). `ants chat`'s Home (`ants-ik7.2`) must list only blockers
escalated to the human on boards they own and drop a resolved one, without mixing in lead-only blockers. This section
specifies the keeper's owner-tier receipt lifecycle, the human-scoped read, the NATS permissions ruling, and the
client/surface contract.

#### Permissions ruling: zero new NATS permissions, zero `PERMISSIONS_VERSION` bump

Audited against `crates/ants-proto/src/permissions/` at `62f5b5e3` (`PERMISSIONS_VERSION = 4`):

| Role / credential | Existing rights at `62f5b5e3` | Change needed for `ants-h0p` |
|---|---|---|
| Human (`Permissions::for_user(human, Role::Human)`) | Already publishes `subject::taskadm_human(human)` (`ants.taskadm.<human>.person`, `permissions/human.rs:112`) and subscribes to `_INBOX.<human>.>` (`permissions/user.rs:176`, covering `subject::taskadm_reply(human)`). Holds **no** `DIRECT.GET` or write on `FORGE_CURSORS_BUCKET` (`permissions/human.rs:301-302` grants `STREAM.CREATE`/`STREAM.INFO` only). | **None.** Human owner-ledger reads travel over existing `subject::taskadm_human(human)` → `subject::taskadm_reply(human)`. |
| Ant / lead daemon (`Permissions::for_user(ant, Role::Ant)`) | Already publishes `subject::taskadm(ant)` (`permissions/user.rs:66`) and `subject::inbox_from(ant)` (for `Tell`), and subscribes to `_INBOX.<ant>.>`. Cannot publish `ants.taskadm.*.person`; zero `FORGE_CURSORS_BUCKET` access. | **None.** `PrepareOwnerTell`, `CommitOwnerTell`, `ResolveBlockerReceipt`, and lead `ReadBlockerLedger` travel over existing `subject::taskadm(ant)`. |
| Assistant (`Permissions::for_assistant(pa, human)`) | Issued for `pa`'s own `UserId`, so it never holds `subject::taskadm_human(human)`, and `permissions/assistant.rs:101-102` withholds `subject::taskadm_human(pa)` (its own human-style subject), leaving only `subject::taskadm(pa)`. | **None.** Assistants ask as ants only and cannot impersonate their human to read the human's owner ledger. |
| Webhook (`Permissions::for_webhook`) | Only `ants.taskadm.<hook>.<board>.webhook`. | **None.** Refused for all blocker-ledger ops in `check_subject` and `check_op`. |
| Web device (`Permissions::for_web(human)`) | Does not publish `subject::taskadm_human(human)` (`permissions/web.rs:235`). | **None in v1.** `ants-web` has no board/Home blocker view yet ([docs/spec/tasks.md](../spec/tasks.md#surfaces), `ants-rix`). If web parity later needs human owner-ledger reads, batch `subject::taskadm_human(human)` into a future `PERMISSIONS_VERSION` bump with Quang's sign-off. |
| Task keeper (`Permissions::for_task_keeper()`) | Already subscribes to `ALL_TASKADM_REQUESTS`, `ALL_HUMAN_TASKADM_REQUESTS`, and `ALL_WEBHOOK_TASKADM_REQUESTS`, and publishes `ALL_TASKADM_REPLIES`, `DIRECT.GET.KV_ants_boards`, `DIRECT.GET.KV_ants_teams`, `DIRECT.GET.KV_ants_forge_cursors.>`, and `$KV.ants_forge_cursors.>` (`permissions/services.rs:255-292`). | **None.** |
| Leaf uplink (`Permissions::for_leaf`) | Unions every listed member's `for_user` publish/subscribe rights (`permissions/leaf.rs:54-91`). | **None.** |

**Ruling:** Zero new NATS permissions, zero human JWT size growth (preserving `max_control_line` headroom), zero
`PERMISSIONS_VERSION` bump (`PERMISSIONS_VERSION` stays `4`), and no credential renewal cutover. All isolation between
owners relies on NATS subject pinning (`ants.taskadm.<human>.person` is unique to `<human>`) plus keeper-side
`TaskRequest::check_subject` and live `BOARDS_BUCKET` `board.owner == request.by` checks.

#### Wire contract (`ants-proto`)

Extend `crates/ants-proto/src/tasks/blocker.rs`, `crates/ants-proto/src/tasks/request.rs`, and
`crates/ants-proto/src/envelope/notice.rs` (pre-1.0, no backward-compatibility shims; because the lead-digest alert
sender is not yet wired on `main` at `62f5b5e3`, nothing writes `blocker_ledger.*` records in production yet, so
renaming `BlockerReceipt::batch_id` to `delivery_id` is safe with zero stored-ledger migration risk):

```rust
/// How a blocker delivery receipt was delivered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockerDeliveryChannel {
    #[default]
    LeadDigest,
    OwnerTell,
}

/// The receipt for a route delivered via a settled lead digest or committed owner escalation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockerReceipt {
    pub key: BlockerReceiptKey,
    pub first_alerted_at: DateTime<Utc>,
    #[serde(default)]
    pub channel: BlockerDeliveryChannel,
    /// LeadDigest: immutable `batch_id` (`blocker-batch:<lead>:<uuid_v7>`).
    /// OwnerTell: deterministic route-scoped Tell UUID string (`key.owner_tell_id()`).
    pub delivery_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
    /// Bounded, redacted one-line summary (`<= BlockerBatchItem::MAX_LINE_BYTES`) for unresolved `OwnerTell`
    /// receipts; cleared to `None` when `resolved_at` is set (and always `None` on `LeadDigest` receipts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<String>,
    /// Primary affected task on `key.board` for an `OwnerTell` receipt, when task-bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
}

/// Maximum in-flight uncommitted owner-escalation intents per owner ledger.
pub const MAX_PENDING_OWNER_TELLS: usize = 64;

/// An in-flight single-route owner escalation intent (`PrepareOwnerTell` -> publish -> `CommitOwnerTell`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingOwnerTell {
    pub key: BlockerReceiptKey,
    pub tell_id: Uuid,
    pub prepared_at: DateTime<Utc>,
    pub prepared_by: UserId,
    pub line: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
}

/// Scoped owner-tier escalation state for one board owner across a lead's requested boards.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerBlockerLedger {
    pub owner: UserId,
    pub receipts: Vec<BlockerReceipt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_tells: Vec<PendingOwnerTell>,
}
```

- **Shared deterministic Tell ID (`BlockerReceiptKey::owner_tell_id`).** Add `BlockerReceiptKey::owner_tell_id(&self) -> Uuid`
  in `ants-proto` (using `sha2::Sha256` over `["blocker", board.as_str(), recipient.as_str(), incident_id, episode_id]`
  joined with `'\0'`, taking the first 16 bytes via `uuid::Builder::from_custom_bytes`, matching `leads::derived_id`).
  Both the keeper and every lead compute the exact same `tell_id`, eliminating competing-lead drift and nil/random IDs.
- **`BlockerLedger` extension.** Add `#[serde(default, skip_serializing_if = "Vec::is_empty")] pub pending_tells: Vec<PendingOwnerTell>`
  to `BlockerLedger`.
- **`TaskOp` additions (`crates/ants-proto/src/tasks/request.rs`):**
  - `PrepareOwnerTell { key: BlockerReceiptKey, tell_id: Uuid, line: String, #[serde(default, skip_serializing_if = "Option::is_none")] task: Option<TaskId> }`
  - `CommitOwnerTell { key: BlockerReceiptKey, tell_id: Uuid }`
- **`TaskOutcome` additions (`crates/ants-proto/src/tasks/request.rs`):**
  - `BlockerLedger { ledger: Box<BlockerLedger>, #[serde(default, skip_serializing_if = "Vec::is_empty")] owner_ledgers: Vec<OwnerBlockerLedger> }`
  - `OwnerTellPrepared { tell: Box<PendingOwnerTell> }`
  - `OwnerTellAlreadyCommitted { receipt: Box<BlockerReceipt> }`
- **Subject and requester gating (`TaskRequest::check_subject` / `TaskRequest::check_op`):**
  - Add `TaskOp::allows_human(&self) -> bool`, returning `true` for `Create`, `Change`, and `ReadBlockerLedger`, and
    `false` for all blocker-ledger write ops (`PrepareBlockerBatch`, `MarkBatchDispatched`, `TakeBlockerBatch`,
    `SettleBlockerBatch`, `AbandonBlockerBatch`, `PrepareOwnerTell`, `CommitOwnerTell`, `ResolveBlockerReceipt`).
  - `check_subject` accepts `ReadBlockerLedger` with `human: true, webhook: false` **only** on
    `subject::taskadm_human(&self.by)` (`ants.taskadm.<by>.person`), and with `human: false, webhook: false` **only** on
    `subject::taskadm(&self.by)` (`ants.taskadm.<by>`). Every blocker-ledger op continues to reject `webhook: true`,
    `fence.is_some()`, and `last.is_some()`.
  - `check_op` refuses human callers on blocker-ledger write ops with `TaskRefusal::Invalid`.
- **Notice kind (`crates/ants-proto/src/envelope/notice.rs`):**
  - Add `NoticeKind::TaskBlocker` (`"task_blocker"`, `is_task() == true`, `needs_action() == true`) so non-stall blocker
    escalations do not overload `NoticeKind::TaskStalled`.

#### Keeper semantics, authorization, and edge cases (`crates/ants-daemon/src/tasks/keeper/blocker_ledger.rs`)

All owner-tier state lives in `FORGE_CURSORS_BUCKET` under `blocker_ledger.<board.owner>` using the same `StoredLedger`
record and single-key CAS loop (`MAX_LEDGER_BYTES = 256 KiB`, `MAX_RESOLVED_RECEIPTS = 256`).

1. **Human-scoped `ReadBlockerLedger { boards }` (`request.human == true`):**
   - Requires `1 <= boards.len() <= MAX_READ_BOARDS` (`256`).
   - Reads live `BOARDS_BUCKET` for each distinct requested board prefix. If **any** requested board does not exist or
     has `board.owner != request.by`, refuse the request with `TaskRefusal::NotAllowed` (never leaks whether another
     owner's board exists or has blockers).
   - Reads **only** `blocker_ledger.<request.by>` (if absent, returns an empty `BlockerLedger`). Never reads any other
     human's or ant's ledger key.
   - Filters `ledger.receipts` to `receipt.channel == BlockerDeliveryChannel::OwnerTell && receipt.key.recipient == request.by && requested.contains(&receipt.key.board)`.
   - Sets `ledger.active_batch = None`, clears `ledger.pending_tells`, and returns `TaskOutcome::BlockerLedger { ledger, owner_ledgers: Vec::new() }`.
   - **Board ownership transfer (`alice -> bob`):**
     - `alice`'s read for `b` returns `TaskRefusal::NotAllowed`, and `alice`'s read for her remaining boards omits `b`'s
       old receipts.
     - **`bob` is told once:** on the next pass, leads read live `BOARDS_BUCKET`, see `board.owner == bob`, check
       `blocker_ledger.bob` in `owner_ledgers`, find no `OwnerTell` receipt for `(b, bob, incident_id, episode_id)`,
       and deliver and commit one `OwnerTell` to `bob` (under `bob`'s distinct `key.owner_tell_id()`) while the blocker
       remains unresolved past the top lead.
     - **Cleanup of `alice`'s stale transferred entries:** so `alice`'s old unresolved `OwnerTell` receipts and
       `pending_tells` for `b` never linger permanently against her `256 KiB` limit, every write CAS on an owner ledger
       (`PrepareOwnerTell`, `CommitOwnerTell`, or `ResolveBlockerReceipt` on an owner ledger) checks live
       `BOARDS_BUCKET` for each distinct `key.board` present in `OwnerTell` receipts and `pending_tells` and **drops
       every `OwnerTell` receipt (resolved or unresolved) and `PendingOwnerTell` whose board no longer exists or has
       `board.owner != owner`** before enforcing `MAX_PENDING_OWNER_TELLS` and `reserve_owner_tell_space`. In addition,
       a late `ResolveBlockerReceipt` naming a former owner (`key.recipient == alice`, `board.owner != alice`) drops
       stale `OwnerTell` receipts and `pending_tells` for `key.board` on `blocker_ledger.alice` without falling into
       the `LeadDigest` branch (see item 5 below).
   - **Board losing its lead after escalation:** `alice` still owns `b`, so `alice` still reads her existing owner
     receipts for `b`; no new owner receipts can be created while `chain.is_empty()`.
   - **Team hierarchy drift while unresolved:** filtering does not require `receipt.key.tier == current_chain.len()`, so
     adding or removing an ancestor team never hides an already-escalated blocker from its owner.

2. **Lead-scoped `ReadBlockerLedger { boards }` (`request.human == false`):**
   - Existing authorization: every requested board must exist and have `request.by` on `leads::chain(&directory, &board.team)`,
     else `TaskRefusal::NotAllowed`.
   - Reads `blocker_ledger.<request.by>` (same lead view as before) **plus**, for each distinct `board.owner` across
     `boards` (in sorted `UserId` order), reads `blocker_ledger.<owner>` and constructs an `OwnerBlockerLedger`
     containing **only** `OwnerTell` receipts and `pending_tells` whose `key.board` is in `boards` and owned by `owner`.
     A lead of board `sq` never sees `quang`'s owner receipts for another board `ants` owned by `quang`.

3. **`PrepareOwnerTell { key, tell_id, line, task }` (ant-only, target `blocker_ledger.<key.recipient>`):**
   - **Validation:** `valid_key(&key)`, `tell_id == key.owner_tell_id()`, `line` non-blank and `<= MAX_LINE_BYTES`
     (`1024`) with no control or Unicode bidi/line-separator characters (`\u{2028}..=\u{202e}` | `\u{2066}..=\u{2069}`),
     scrubbed with `Redactor::default()` and re-checked `<= MAX_LINE_BYTES`; if `task` is `Some(id)`, require
     `id.board() == key.board`.
   - **Authorization:** live `board = stores.board(&key.board)` exists, `chain = leads::chain(&directory, &board.team)`
     is **non-empty** (enforcing the leadless-board rule) and contains `&request.by`, `key.recipient == board.owner`, and
     `key.tier == chain.len()`. Otherwise `TaskRefusal::NotAllowed`.
   - **Deduplication (chain-drift safe):**
     - If `ledger.receipts` already holds an `OwnerTell` receipt with the same `(board, recipient, incident_id, episode_id)`
       (unresolved or resolved), return `TaskOutcome::OwnerTellAlreadyCommitted { receipt }` (`changed = false`) — zero
       duplicate `Tell`s.
     - If `ledger.pending_tells` already holds an entry with the same `(board, recipient, incident_id, episode_id)`
       (e.g., competing lead in the same chain or retry after a crash before `CommitOwnerTell`), return
       `TaskOutcome::OwnerTellPrepared { tell: existing }` (`changed = false`).
   - **Bounds, stale-owner cleanup, and space reservation:** sweep transferred-out boards (dropping any `OwnerTell`
     receipts and `pending_tells` on `blocker_ledger.<owner>` whose board no longer exists or has `board.owner != owner`),
     drop any stale `pending_tells` older than `RETENTION` (`30d`), check `ledger.pending_tells.len() <
     MAX_PENDING_OWNER_TELLS` (`64`), append the new `PendingOwnerTell`, and run `reserve_owner_tell_space` (verifying
     that committing every pending tell into a `BlockerReceipt` plus future `resolved_at` timestamps fits within
     `MAX_LEDGER_BYTES = 256 KiB`, evicting oldest resolved receipts first if needed; refusing with
     `TaskRefusal::Invalid` if still over limit). Commit via CAS and return `TaskOutcome::OwnerTellPrepared { tell }`.

4. **`CommitOwnerTell { key, tell_id }` (ant-only, target `blocker_ledger.<key.recipient>`):**
   - **Validation & authorization:** `valid_key(&key)`, `tell_id == key.owner_tell_id()`, board exists, `chain` is
     non-empty and contains `&request.by`, and `key.recipient == board.owner`. Does not reject if `chain.len()` shifted
     after `PrepareOwnerTell` already froze the pending intent.
   - **Transitions:**
     - Sweep transferred-out boards on `blocker_ledger.<owner>` (dropping `OwnerTell` receipts/`pending_tells` for
       boards where `current_board.owner != owner`).
     - If `ledger.receipts` already contains an `OwnerTell` receipt for `(board, recipient, incident_id, episode_id)`
       with `delivery_id == tell_id.to_string()`, return `TaskOutcome::LedgerUpdated` (`changed = false` unless cleanup
       modified the ledger) — idempotent for lost RPC replies and competing leads.
     - If a matching `PendingOwnerTell` exists for `(board, recipient, incident_id, episode_id)` with `tell_id`, remove
       it and insert `BlockerReceipt { key: pending.key, first_alerted_at: server_now, channel: OwnerTell, delivery_id:
       tell_id.to_string(), resolved_at: None, line: Some(pending.line), task: pending.task }` in one atomic CAS; return
       `TaskOutcome::LedgerUpdated`.
     - Otherwise (never prepared, or already cleared by `ResolveBlockerReceipt` before commit), return
       `TaskOutcome::LedgerChanged` (`changed = false` unless cleanup modified the ledger).

5. **`ResolveBlockerReceipt { key }` (ant-only, target `blocker_ledger.<key.recipient>`):**
   - Authorized to any lead in non-empty `leads::chain(&directory, &board.team)`. Chooses behavior by ownership and
     receipt channel (never by whether `key.recipient` is still on `chain`):
   - **Current owner ledger (`key.recipient == board.owner`):**
     - Sweeps transferred-out boards on `blocker_ledger.<board.owner>` (dropping any `OwnerTell` receipts and
       `pending_tells` whose board no longer exists or has `current_board.owner != board.owner`).
     - Finds any unresolved `OwnerTell` receipt matching `(board, recipient, incident_id, episode_id)` (robust to
       `chain.len()` changes), sets `resolved_at = Some(server_now)`, and clears `line = None` (keeping `key`,
       `first_alerted_at`, `channel`, `delivery_id`, `resolved_at`, and `task` compact for the 256-receipt cap).
     - Removes any matching uncommitted `PendingOwnerTell` for `(board, recipient, incident_id, episode_id)` so a cleared
       blocker never commits late.
     - Prunes resolved receipts oldest-first past `MAX_RESOLVED_RECEIPTS = 256`.
   - **Any other recipient (`key.recipient != board.owner`, whether still on `chain`, rotated off `chain`, or a former owner):**
     - Resolves any unresolved `LeadDigest` receipt (`receipt.channel == BlockerDeliveryChannel::LeadDigest`) matching
       exact `key` (`resolved_at = Some(server_now)`) and prunes resolved receipts oldest-first past `256` — preserving
       exact-key resolution for a lead that rotated off the chain after receiving a digest.
     - Drops any stale `OwnerTell` receipts and `pending_tells` for `key.board` on `blocker_ledger.<key.recipient>`
       (since `key.recipient != board.owner`, they no longer own `key.board`), without touching `LeadDigest` receipts.
   - Idempotent (`LedgerUpdated`, `changed = false`) if already resolved or absent and no cleanup was needed.

#### Lead escalation and `ants chat` Home consumption (`leads/follow.rs`, `ants-ik7.2`)

- **Lead escalation (`crates/ants-daemon/src/tasks/leads/`):**
  - On each fresh, complete pass where `escalate_after.is_some()` and `!chain.is_empty()`, after checking `owner_ledgers`
    from `ReadBlockerLedger`:
    - If a blocker reaches `tier == chain.len()` (unacted past the top lead, obeying the `TELL_WITHIN` / cold-boot
      lead-first rule in [Unified delivery protocol](#unified-delivery-protocol-deduplication-replacement-overflow-resolution-and-reopen))
      and has no committed `OwnerTell` receipt for `(board, owner, incident_id, episode_id)`:
      1. Call `PrepareOwnerTell { key, tell_id: key.owner_tell_id(), line, task }` (`line` redacted, untrusted task
         titles omitted, naming task/cause/next action).
      2. If `OwnerTellAlreadyCommitted { .. }`, stop (`0` duplicates).
      3. If `OwnerTellPrepared { tell }`, publish the `Tell` envelope (`id: tell.tell_id`, `Nats-Msg-Id: tell.tell_id`,
         `NoticeKind::TaskBlocker`, thread `task_thread(task)` or `board_thread(board)`) to `board.owner`'s inbox.
      4. Call `CommitOwnerTell { key: tell.key, tell_id: tell.tell_id }`.
    - When a blocker clears on fresh affirmative evidence, resolve both any unresolved lead receipt on
      `blocker_ledger.<me>` and any unresolved owner receipt (or stale `PendingOwnerTell`) for that route seen in
      `owner_ledgers` via `ResolveBlockerReceipt`.
- **`ants chat` Home (`ants-ik7.2`):**
  - Cached with `Read::Boards`: after reading `BOARDS_BUCKET`, collect `owned = boards.iter().filter(|b| b.owner == me)`.
    When `owned` is non-empty, send one `TaskOp::ReadBlockerLedger { boards: owned }` using the human's credentials
    (`Requester::Human(me)`, zero RPCs when `owned` is empty). If the keeper is unreachable, fail closed (do not promote
    lead-only blockers to Home).
  - Keep only receipts where `receipt.channel == OwnerTell && receipt.resolved_at.is_none()`.
  - Correlate each unresolved owner receipt with live `Boards.blockers` (`ants_client::blockers::active`) by
    `(receipt.key.board, receipt.key.incident_id)` (matching `BlockerReceiptKey::for_wait_cycle` for long wait cycles)
    to render live task, owner, cause, elapsed duration, and next safe action; fall back to `receipt.line`, `receipt.task`,
    and `receipt.first_alerted_at` when a blocker kind is not locally derived (e.g., `OverdueWake` before local telemetry
    or v2 forge blockers).
  - **Exact Home notice filter rule:** because the `Tell` envelope is published between `PrepareOwnerTell` and
    `CommitOwnerTell`, an unread `NoticeKind::TaskBlocker` envelope can exist in the human's inbox without a committed
    receipt (still pending, or cleared by `ResolveBlockerReceipt` before commit so `CommitOwnerTell` returned
    `LedgerChanged`). Therefore, a `NoticeKind::TaskBlocker` inbox notice shows on Home **only** while the owner's
    `ReadBlockerLedger` holds an unresolved `OwnerTell` receipt (`channel == OwnerTell && resolved_at.is_none()`) with
    `delivery_id == envelope.id.to_string()` on a board the human currently owns. A `NoticeKind::TaskBlocker` notice
    whose receipt is still pending, was cleared before commit, or carries `resolved_at.is_some()` **stays hidden on
    Home**, and Home renders at most one row per unresolved `OwnerTell` receipt (never duplicating an active ledger item
    with a separate unread inbox notice).

#### Surface summary for `ants-h0p`

| Surface | Impact in `ants-h0p` |
|---|---|
| CLI (`ants board` / `ants task`) | No new CLI subcommand in `ants-h0p`; `ants-proto` wire types and keeper RPCs are ready for CLI/chat callers. |
| `ants chat` | Consumed by the Home half of `ants-ik7.2` (blocked on `ants-h0p`) via human `ReadBlockerLedger`, cached with `Read::Boards`. |
| Web client | None (`Permissions::for_web` unchanged; no web board/Home blocker view yet per `ants-rix`). |
| MCP tools | None (zero new MCP tools; leads use daemon loops, humans use `ants chat`/CLI). |
| Admin orders | None. |
| `ants doctor` | None (existing `task changes` human probe already exercises `subject::taskadm_human`). |
| Docs | Update [docs/architecture/tasks.md](../architecture/tasks.md#blocker-digest-ledger), [docs/transport.md](../transport.md#client-connections), and [docs/tasks.md](../tasks.md#clocks-stalls-and-the-leads-digest). |
| `contrib/skills/` | None in `ants-h0p` (lead digest skill updates stay with `ants-w62`). |

#### Required verification fixtures (`ants-h0p`)

1. **Escalation past top lead → owner-tier receipt:** Isolated fixture with a led board (`chain.len() >= 1`),
   `escalate_after`, and a blocker unacted past the top lead → `PrepareOwnerTell` → `NoticeKind::TaskBlocker` published
   with deterministic `tell_id` → `CommitOwnerTell` writes `BlockerReceipt { channel: OwnerTell, key.tier == chain.len(),
   resolved_at: None }` on `blocker_ledger.<board.owner>`. Competing chain leads and retries emit `0` duplicate notices
   and `1` receipt; a leadless board (`chain.is_empty()`) is refused with `NotAllowed`.
2. **Credentialed human-scoped read & isolation (`crates/ants-operator/src/auth/tests/tasks.rs`):** Under real NATS credentials
   (`PERMISSIONS_VERSION = 4`, unchanged):
   - Board owner `alice` reads `blocker_ledger.alice` via `subject::taskadm_human(alice)` (`TaskOp::ReadBlockerLedger`)
     and sees only her owned boards' `OwnerTell` receipts (never lead-only receipts, never `pending_tells`).
   - Non-owner human `bob` asking for `alice`'s board is refused with `TaskRefusal::NotAllowed` and cannot read
     `blocker_ledger.alice`.
   - Human `alice` cannot read/write `FORGE_CURSORS_BUCKET` directly and is refused on all blocker-ledger write ops
     (`PrepareOwnerTell`, `CommitOwnerTell`, `ResolveBlockerReceipt`, `PrepareBlockerBatch`, etc.).
   - Ant `dev-a` and assistant `pa` of `alice` cannot publish on `subject::taskadm_human(alice)` or forge `human: true`
     on `subject::taskadm(dev-a)`.
   - After board ownership transfers from `alice` to `bob`, `alice`'s read for that board returns `NotAllowed`; leads
     tell `bob` once (distinct `tell_id`, committed on `blocker_ledger.bob`, readable by `bob`); and either a subsequent
     write CAS on `blocker_ledger.alice` or a late `ResolveBlockerReceipt` naming `alice` for that board drops `alice`'s
     stale `OwnerTell` receipts and `pending_tells` for the transferred board so they do not consume her `256 KiB` cap.
3. **Resolution, cleared-before-commit race, and reopen:**
   - Lead calls `ResolveBlockerReceipt` (including after `chain.len()` changed) → owner receipt carries
     `resolved_at: Some(server_now)` and `line: None`, any stale `PendingOwnerTell` is cleared, and `alice`'s subsequent
     `ReadBlockerLedger` returns that receipt with `resolved_at.is_some()`. A subsequent reopen with a new `episode_id`
     escalates once with a new unresolved receipt.
   - *Cleared-before-commit race:* `PrepareOwnerTell` → publish `NoticeKind::TaskBlocker` (`envelope.id = tell_id`) →
     `ResolveBlockerReceipt` clears `PendingOwnerTell` before commit → `CommitOwnerTell` returns `LedgerChanged` (no
     receipt written) → owner's `ReadBlockerLedger` returns no matching unresolved receipt with `delivery_id == tell_id`
     → Home hides the `NoticeKind::TaskBlocker` notice (`0` Home items).
   - *Lead rotated off chain:* lead A receives a `LeadDigest` receipt on `board`, A leaves `board`'s lead chain, another
     lead still on `board`'s chain calls `ResolveBlockerReceipt` with A's key → A's `LeadDigest` receipt gets
     `resolved_at: Some(server_now)`.
4. **Bounds & space reservation:** `MAX_PENDING_OWNER_TELLS`, `MAX_LINE_BYTES`, `Redactor` scrubbing, control/bidi
   rejection, `task.board() == key.board`, `tell_id == key.owner_tell_id()`, and `MAX_LEDGER_BYTES` resolved-receipt
   eviction under `PrepareOwnerTell`.

### Unified delivery protocol: deduplication, replacement, overflow, resolution, and reopen

```text
          fresh affirmative evidence
  [None] ----------------------------> [Active (episode E1)]
                                          |    ^      |
              stale/missing/clock err     |    |      | fresh affirmative clearance
              (never clears, keeps E1)    v    |      v
                                       [Unknown]   [Resolved (E1, resolved_at)]
                                                      |
                        new provable episode (E2)     |
                        (new edge / new outage /      |
                         new fence+wake / new head)   v
                                                   [Active (episode E2)]
```

1. **Per-route receipt check BEFORE batching.** On each pass, read `blocker_ledger.<me>` from the keeper (failing
   closed on read error). Filter every currently active, authorized candidate route `(board, recipient = me, tier = mine,
   incident_id, episode_id)` against `ledger.receipts`:
   - Any route already in `ledger.receipts` is **delivered** (`first_alerted_at = receipt.first_alerted_at`,
     `repeated_alerts_per_incident == 0`) — across `SESSIONS_BUCKET` loss/expiry, past `WAKE_DEDUP = 7d` or
     `RETENTION = 30d`, when digest membership shrinks (`{A, B}` delivered, `B` clears, restart sees only `{A}`), and
     across stage/sub-cause progression without clearance.
   - Only unreceipted active routes (`unreceipted_active`) are eligible for delivery.

2. **Reconcile any in-flight `active_batch` BEFORE regrouping.**
   - **`active_batch` is `Prepared` (crash before publish, or crash after publish before `MarkBatchDispatched`):**
     Keep the batch while it has an authorized route and remains within retention. Dispatch that frozen batch
     (immutable
     `batch_id`, rendered from `items` + `overflow_count`, `replaces`) via `OwnWakes::wake_replacing`, then call
     `MarkBatchDispatched(batch_id, message_id)`:
     - If the prior run crashed *before* publish: `Prepared` has zero receipts, so the first alert is delivered now
       (never suppressed).
     - If the prior run crashed *after* publish: within `WAKE_DEDUP = 7d`, `OwnWakes` sees `mark.sent == true` and
       returns `Ok` without re-publishing (`provider/wake.rs:306-308`); even past `WAKE_DEDUP = 7d` if `OwnWakes`
       mints a new `envelope.id`, `TakeBlockerBatch` admits at most one `owner_message_id` (and returns
       `BatchSuperseded` to every duplicate copy or after `SettleBlockerBatch` clears `active_batch`).
   - **`active_batch` is `Accepted { owner_message_id, accepted_at }` (in-flight handling or pre-prompt hold):**
     Do **not** replace or prepare a new batch while `active_batch` is `Accepted` (`PrepareBlockerBatch` refuses with
     `LedgerChanged`); wait for `SettleBlockerBatch` (or `AbandonBlockerBatch` on bury/withdrawal, or `server_now -
     accepted_at >= RETENTION` if abandoned past retention).
   - **`active_batch` is `Dispatched` (unread in inbox, awaiting `TakeBlockerBatch`):**
     - If `server_now - dispatched_at >= RETENTION` (`30d`, unread message expired in `ANTS` without ever being
       accepted): supersede the expired unconsumed batch via `PrepareBlockerBatch(expected_active: Some(old_id))`.
     - Otherwise, if no new unreceipted route requires updating the unread batch (or the unread batch is already full at
       `MAX_LISTED = 20` with equal-or-higher priority active routes), wait — zero duplicate wakes and zero churn.

3. **Serialized unread replacement vs receiver acceptance (`A` then `B`, both race orders).**
   - Suppose `active_batch` is `B1` (`Dispatched`, `items = [A]`) and new unreceipted route `B` arrives (while `A`
     remains active and authorized). Submit a replacement draft with `items = [A, B]` (`A` kept as a first-class member;
     only resolved or newly unauthorized items from `B1` are dropped) and call
     `PrepareBlockerBatch` with the observed generation and active ID `B1`. The keeper assigns `B2` and records `replaces: Some(B1)`.
   - Because both `PrepareBlockerBatch` and `TakeBlockerBatch` serialize on one CAS in `blocker_ledger.<lead>`,
     **exactly one wins**:
     - **Order 1 (`PrepareBlockerBatch(B2)` wins first):** `active_batch` atomically becomes `B2 { Prepared, [A, B] }`.
       - If late `B1` arrives at the receiver (`Replaced::Kept` or before `withdraw(B1)` finishes), `TakeBlockerBatch(B1,
         msg1)` sees `active_batch != Some(B1)` → returns **`BatchSuperseded`** (`0` turns, `0` receipts).
       - If `withdraw(B1)` succeeds and `publish(B2)` succeeds → `B2` delivers `[A, B]` once via `TakeBlockerBatch(B2)`
         → harness prompt covers exact `[A, B]` → `SettleBlockerBatch(B2)` commits both `A` and `B` atomically.
       - If `withdraw(B1)` succeeds and `publish(B2)` fails or crashes (`provider/wake.rs:311,340`) → `B2` stays durably
         `Prepared` with `[A, B]` and reconciles cleanly on the next pass/restart (`0` lost coverage for `A` or `B`).
     - **Order 2 (`TakeBlockerBatch(B1, msg1)` wins first):** `active_batch` atomically becomes `B1 { Accepted {
       owner_message_id: msg1 }, [A] }`.
       - `PrepareBlockerBatch(B2, expected_active: Some(B1))` sees `B1` is `Accepted` → **refused with
         `LedgerChanged`** (`B2` is never prepared with `[A, B]` and never published while `B1` is in flight!).
       - `B1` runs its harness turn covering exact `[A]`, then `SettleBlockerBatch(B1, msg1)` commits `A`'s receipt and
         clears `active_batch = None`.
       - Next pass sees `A` already receipted and `B` unreceipted → prepares and delivers **`B2` covering `[B]` only**
         (a frozen `[A, B]` prompt NEVER runs after `A` was committed!).

4. **Recoverable receiver intake vs settled handling (zero lost first deliveries, zero double turns).**
   - When the lead daemon takes up an inbox envelope whose `wake_id` starts with `"blocker-batch:"`
     (`delivery/attempts.rs:134-145`, `provider/wake.rs:336`):
     1. **Intake (`TakeBlockerBatch`):** before starting the harness, call `TaskOp::TakeBlockerBatch { batch_id,
        message_id: envelope.id }`.
        - `BatchSuperseded` → skip harness turn and ack JetStream (`0` prompts, `0` receipts).
        - `BatchAccepted { items, prompt_text }` → run the harness turn using the keeper's authoritative `prompt_text`
          (not raw envelope text, guaranteeing exact membership and post-authority-recheck lines).
        - *Lost RPC reply / crash before turn / pre-prompt hold (`SignedOut`, `Limited`, `StartFailed` at
          `daemon/handling.rs:127-164`):* `SettleBlockerBatch` has NOT run and JetStream has NOT acked `envelope.id`;
          `active_batch` remains `Accepted { owner_message_id: envelope.id }` with zero premature receipts. On
          redelivery/retry of the SAME `envelope.id` (`attempts.rs:134-145` resumes `Started`/`Retrying`),
          `TakeBlockerBatch` rechecks board-lead authority and returns `BatchAccepted` (`Resume`) with the exact
          authorized `prompt_text` so the lead receives the prompt **once**! Any other copy (`msg_dup !=
          owner_message_id`) receives `BatchSuperseded`.
     2. **Settlement (`SettleBlockerBatch`):** once the harness turn succeeds and **before** JetStream `ack`
        (`AGENTS.md`: ack only after effects are stored), call `TaskOp::SettleBlockerBatch { batch_id, message_id:
        envelope.id }`. One atomic CAS commits `DeliveryReceipt` (`first_alerted_at = server_now`) for every item in
        `active_batch.items` and clears `active_batch = None`.
        - *Lost `SettleBlockerBatch` RPC reply / crash before JetStream ack:* on redelivery of `envelope.id`,
          `active_batch` is already `None` (receipts committed), so `TakeBlockerBatch` returns `BatchSuperseded` and
          acks JetStream with **zero second turns**.
     3. **Terminal non-delivery (`AbandonBlockerBatch`):** if the envelope is permanently buried (`handling.rs:180`) or
        human-withdrawn (`handling.rs:128`) before settlement, call `AbandonBlockerBatch` to clear `active_batch`
        without writing false receipts.

5. **Bounded overflow beyond `MAX_LISTED = 20` (`leads.rs:52,220-234`).**
   - Order `unreceipted_active` deterministically by `(priority, board, incident_id)` and slice to **`items =
     unreceipted_active[..MAX_LISTED]` (`<= 20`)**, recording `overflow_count = unreceipted_active.len().saturating_sub(MAX_LISTED)`.
     When `overflow_count > 0`, the keeper appends `"<overflow_count> more active blockers queued for the next
     digest."`. The planned `ants board blockers` command will show the full list.
   - **Receipt ONLY represented routes:** `PendingDigestBatch.items` and `SettleBlockerBatch` include **only** the `<=
     20` routes rendered in the prompt. Route 21+ stays unreceipted and is **never** silently suppressed.
   - **Bounded forward progress:** once `SettleBlockerBatch` commits routes `1..20` and clears `active_batch`, the next
     reconciliation pass immediately prepares and dispatches `B2` with routes `21..` (`ceil(N / 20)` batches total).
     While `B1` is `Dispatched` and already full at 20 active routes, do not churn-replace `B1` for lower-priority
     arrivals (a strictly higher-priority arrival, e.g. P0, may preempt route 20 while `Dispatched`, leaving the
     displaced route unreceipted to carry forward into `B2`).

6. **Two Day-5 / Day-40 histories & newly assigned leads.**
   - *Alerted Day 5 → offline → Day 40 (`SESSIONS_BUCKET` expired `NotFound`):* `ReadBlockerLedger` returns the lasting
     Day-5 `DeliveryReceipt` (`first_alerted_at = Day 5`); even if Pass 1 on Day 40 hits `Unknown`, once fresh evidence
     returns, `unreceipted_active` is empty → **zero** repeated digest and real `first_alerted_at = Day 5`.
   - *Offline Day 0 → Day 40 (Day-5 event never alerted):* `ReadBlockerLedger` has no receipt; Pass 1 `Unknown` emits
     nothing; Pass 2 fresh affirmative evidence prepares, accepts, prompts, and settles one batch → `SettleBlockerBatch`
     commits real `first_alerted_at = Day 40`.
   - *Newly assigned lead on Day 40:* ledgers are keyed by `recipient` (`blocker_ledger.<new_lead>`), so the new lead
     has no receipt and receives **one** alert with real `first_alerted_at = Day 40`.

7. **Escalation & Owner `Tell` (`NoticeKind::TaskBlocker`).** Per participating board route (`RouteKey { board,
   incident_id }`): primary board lead (`chain[0]`) first → climbs `chain[1..]` each `escalate_after` while unacted on
   → past the top lead escalates to `board.owner` via a **route-scoped** deterministic-ID `Tell`:
   `tell_id = derived_id(&["blocker", board.prefix.as_str(), board.owner.as_str(), incident_id, episode_id])`
   (extending `leads.rs:443-448`), tracked in keeper-owned `blocker_ledger.<board.owner>` (`tier = chain.len()`):
   - If `ledger.receipts` already contains the route → never re-send (`0` duplicates across restarts, Day 40 outages,
     and competing chain leads).
   - Otherwise, in normal live operation (`server_now - owner_at <= TELL_WITHIN = 23h`, where `owner_at = event_at +
     escalate_after * chain.len()`), call `PrepareOwnerTell { key, tell_id, line, task }`, publish the `Tell` with
     `Envelope.id = tell_id` (`ANTS` `DUPLICATE_WINDOW = 24h` deduplicates competing leads and retries), and call
     `CommitOwnerTell { key, tell_id }` (persisting the permanent receipt with `first_alerted_at = server_now`). If the
     entire lead chain was offline past `TELL_WITHIN` with neither lead nor owner receipts yet, alert the returning lead
     first (`first_alerted_at = server_now`) and escalate to `board.owner` only if unacted on after `escalate_after`
     (Principle 2: route failures to leads before human escalation). *(Explicit bounded caveat for human `OwnerTell`,
     which has no receiver-side daemon `TakeBlockerBatch`/`SettleBlockerBatch`: if a lead crashes in the sub-second
     window between `publish_json` and `CommitOwnerTell` AND stays offline > 24h with no other chain lead committing it,
     the pending `PrepareOwnerTell` entry re-publishes on recovery rather than risking a silently lost first human
     alert.)*
   - Distinct boards with distinct owners in the same cross-board cycle use distinct `(board, owner)` `Tell` IDs (never
     colliding on stream-wide `Nats-Msg-Id` or skipped by a shared ancestor lead's `sent_tells`), while multiple leads
     on the same board's chain observing at different times compute the exact same `Tell` ID and share one `OwnerTell`
     receipt.
   - A board with `chain.is_empty()` receives no alerts, digests, or owner notices
     ([docs/spec/tasks.md](../spec/tasks.md#boards)).

---

## Metrics and observability (`ants-ik7`)

Every episode emits structured `tracing` events (`target: "ants::blockers"`) and persists timestamps in
`DeliveryReceipt` / `StoredIncident` / `ResolvedTombstone` for `ants-ik7` isolated fixture rollups:

| Metric | Formula / source | Requirement |
|---|---|---|
| `event_at` | Authoritative origin timestamp (closing edge `TaskEvent.at`, `drain_since`/`unserved.since`, `queued_at`, forge `eligible_since`) | Labeled with clock provenance |
| `first_detected_at` | NATS `server_now` at `None -> Active` | Persisted in local cache across restarts |
| `first_alerted_at` | Authoritative `DeliveryReceipt.first_alerted_at` (NATS `server_now` when actual delivery is recorded; `None` until delivered) | Never fabricated; durable in keeper lasting state across expiry/restarts |
| `resolved_at` | NATS `server_now` on fresh affirmative clearance | Never set on stale/missing reads |
| `first_resumed_at` | NATS `server_now` of first progress after clearance (`started_at`, `AttemptStarted`, `WaitSet`, or `Closed`) | Verified in `ants-ik7` fixtures |
| `detection_latency_ms` | `first_detected_at - event_at` | Measured and asserted |
| `alert_latency_ms` | `first_alerted_at - event_at` | Measured and asserted |
| `resume_latency_ms` | `first_resumed_at - event_at` (plus `clearance_to_resume_ms = first_resumed_at - resolved_at`) | Measures recovery |
| `repeated_alerts_per_incident` | Alerts emitted for an unresolved `(board, recipient, tier, incident_id, episode_id)` | `0` across ticks, reconnects, membership changes, stage progression, expiry, and restarts |
| `manual_interventions` | Count of human/lead actions recorded during the episode | Separates automated vs manual recovery |
| `active_attempts`, `restarts` | Observed live attempt count on affected tasks + daemon/keeper restarts | Verifies `active_attempts <= 1` and restart survival |

---

## Surfaces

Every surface consumes the same `ants-proto` types and `ants-client` pure derivation helpers:

- **CLI.**
  - Extend `ants board show <PREFIX> [--json]` and `ants task show`/`why <ID> [--json]` with active `blockers` and
    explicit `unknown_detectors`. On human credentials, check `keeper::announcement` (`permissions/human.rs:305,308`):
    when a forge announcement is present (`Ok(Some(_))`), list Cases 4–5 under `unknown_detectors` as
    `UnsupportedContract` in v1 pending `hub-o6r`/`hub-2f6`; when no forge is configured (`Ok(None)` or bucket absent),
    mark Cases 4–5 `NotApplicable` and omit them completely (`ants-lxj`). Always surface unreadable/stale sources or
    truncated wake coverage in `unknown_detectors`.
  - Add `ants board blockers [PREFIX] [--json]` as a read-only colony-wide operator/lead view across all readable boards
    (or filtered to `PREFIX`), showing each active blocker's task, PR, owner, cause, elapsed time, evidence links, and
    next safe action alongside `unknown_detectors` (omitting `NotApplicable` forge detectors on no-forge colonies).
- **`ants chat`.**
  - Under **Work** (board view): show active board blockers (wait cycles, unserved workers, overdue wakes) derived via
    shared `ants-client` helpers.
  - Under **Home**: show escalated unresolved blockers on owned boards alongside stalled tasks and empty boards (routine
    attempt progress stays off Home per [docs/spec/tasks.md](../spec/tasks.md#tasks-for-a-person)), backed by the board
    owner's human-scoped `ReadBlockerLedger` read ([Owner-tier escalation and human-scoped read](#owner-tier-escalation-and-human-scoped-read-ants-h0p))
    so lead-only blockers stay off Home and resolved blockers drop once `resolved_at` is recorded.
  - `/board` and `/task` inherit CLI output directly.
- **Web client.**
  - Pure, I/O-free blocker derivation (`ants_client::blockers`) compiles for `wasm32-unknown-unknown` with zero runtime
    or tokio dependencies.
  - No new web view and no `Permissions::for_web` expansion in v1: the web client has no board view yet
    ([docs/spec/tasks.md](../spec/tasks.md#surfaces), `ants-rix`). When `ants-rix` lands board parity, it plugs
    directly into `ants_client::blockers` with zero duplicated logic.
- **MCP tools of an ant.**
  - **Zero new MCP tools** ([docs/spec/tasks.md](../spec/tasks.md#surfaces)).
  - Extend `task(action: "show")` and `task(action: "why")` to include bounded, redacted active blocker evidence for
    that task (cycle chain, unserved assignee readiness, overdue wake stage).
  - Lead ants receive structured blocker sections in their existing `digest-<lead>` wake and act via existing `task`
    actions only.
- **Admin orders.**
  - **None** ([docs/spec/tasks.md](../spec/tasks.md#surfaces)). Blocker detection is read-only; machine interventions
    continue using existing `AdminOp::Restart` / `Pause` / `Resume` / `ReadSettings`.
- **`ants doctor`.**
  - Extend `crates/ants-operator/src/doctor/tasks.rs` (`findings`) to run the same shared v1 checks on demand: cross-board wait
    cycles (`ants-9l7`), workers with fresh heartbeats not accepting work or past reload drain bound (`ants-mr9` /
    `ants-mdu`) alongside the existing offline/unserved check, and overdue wakes (`ants-q5y`).
  - Keep `check_forge_state` (`doctor/tasks.rs:176-235`) for stale `meta.<source>` and never warn on colonies without a
    forge ([docs/spec/tasks.md](../spec/tasks.md#guards)).
- **Docs.**
  - Update [docs/tasks.md](../tasks.md#clocks-stalls-and-the-leads-digest) and [docs/tasks.md](../tasks.md#limits)
    (replacing the in-memory-only digest note with persisted incident state, event-driven watches with bounded
    reconciliation, v1 cases, and `Unknown` fail-closed semantics).
  - Update [docs/config/tasks.md](../config/tasks.md#clocks) (`wake_start`, `wake_capacity`),
    [docs/cli.md](../cli.md), and [docs/architecture/tasks.md](../architecture/tasks.md) (two-plane ACL boundary).
- **`contrib/skills/`.**
  - Update `contrib/skills/ants-tasks/SKILL.md` (lead digest guidance) to document the new digest sections (`Wait
    cycles`, `Unserved workers`, `Overdue wakes`), `Unknown` vs proven states, safe lead actions, and the rule against
    bypassing review, merge, or consent gates.

---

## Verification plan (isolated fixtures)

All verification runs against isolated test fixtures (no live colony or production policy mutation):

1. **Per-case detection & schema completeness.** Verify `task`, `PR`, `owner`, `fence`, `head`, `cause`, `timestamps`,
   NATS-clock `elapsed_secs`, `visibility`, bounded/redacted `evidence_links`, and `next_safe_action` for:
   - Cross-board wait cycles (`#231`/`#236` shape and 3-hop cross-board loop via `ants-9l7`). Check edge attribution
     with parallel dependency and wait edges, stable identity after title, priority and note edits, and a fresh episode
     after reopen or edge removal and re-addition, including a restoration in the same microsecond. Check the
     canonical path with dotted IDs whose textual and numeric order differ. Expired or fired waits, stale fences or
     review rounds, missing or closed endpoints, and landed or replaced results cannot supply a live edge.
     Check that a later unreadable record takes precedence over an earlier replay mismatch.
   - Fresh-heartbeat worker unable to accept work / overdue drain (`ants-mr9`/`ants-mdu` shape) vs offline worker.
   - Overdue wakes across all active sub-causes (`wake_not_queued`, `wake_queued_undelivered`, `wake_waiting_capacity`,
     `wake_admitted_not_started`) with affirmative `WakeRecord` + `reconcile_attempts >= 1` evidence, plus `ants-ps0`
     turn-end race negative control.
   - Forge cases: on a colony with **no forge** (`FORGE_STATE_BUCKET` absent or empty `meta.*`), Cases 4–5 return
     `NotApplicable` and show nothing on CLI/chat/doctor (`ants-lxj`); on a colony **with an active forge**, both return
     `BlockerStatus::Unknown { reason: UnsupportedContract }` with zero alerts in v1; plus unit tests on keeper-side
     `blockers.rs` gate invariants (stale `meta >= 5m`, source switch, head change, missing attribution, leadless board
     suppression, and `Permissions::for_user()` ant ACL denial on `FORGE_STATE_BUCKET` / `ANTS_FORGE`).
2. **Stale / missing / partial / truncated data → `Unknown` (zero false positives, zero false clearances).**
   - Inject `COLONY_BUCKET` read failure → zero false `"served by no daemon"` alerts and active incidents move
     `Active -> Unknown` without clearing.
   - Inject `leads/follow.rs::entries` failure on `due(holder_a)` while `due(holder_b)` remains readable → `holder_a`
     cannot clear a prior incident, does not imply idle/capacity (`is_idle == false`, `at_cap` not cleared), and moves
     to `Unknown { SourceReadFailed }`; `holder_b` continues normal detection and resolution; recovering `due(holder_a)`
     restores `Active` (zero duplicate alerts) or confirms `Resolved`.
   - Inject unreadable `BoardTasks::unreadable` and failed board reads → `Unknown { SourceReadFailed }`.
   - Inject `STREAM.INFO` clock error → `Unknown { ClockUnavailable }`.
   - Older `ColonyEntry` omitting `ants-mdu` or `wake_telemetry: None` → `Unknown { UnsupportedContract }`, zero alerts,
     zero clearances.
   - `WakeTelemetry` overflow (`truncated == true`, > `MAX_WAKE_RECORDS` live wakes) → omitted wakes yield
     `Unknown { TruncatedCoverage }` with zero alerts, retries, escalations, or clearances.
   - Worker startup recovery of `{ant}.wake.*` via `{ant}.wake_index` + held-task `wake_id`s using exact-key direct gets
     only (verified under `Permissions::for_user()` with zero prefix-scan grant and unchanged `MessageMark` / `TaskDue`).
3. **Legitimate long turns, waits, busy peers, and leadless boards.**
   - **Long healthy turn (20m+):** `Running` or `WaitFired` attempt with `wake_is_current == true` and retained
     `WakeRecord { started_at: Some(t0) }`; a lead starting at minute 6 observes affirmative start and emits zero alerts.
   - **Lead restart across harness start:** lead alerts at minute 5, harness starts at minute 6 (retaining `started_at`
     receipt while `wake_is_current`), lead restarts at minute 7 and observes fresh affirmative clearance (`Resolved`).
   - Armed waits before `deadline + WAIT_GRACE`; wakes with `reconcile_attempts == 0` awaiting `ants-q5y` first pass.
   - Busy worker (`Activity::Working`, `handling > 0`) within normal capacity threshold; graceful reload drain within
     `ants-mr9` bound; active `fallback` covering primary hold.
   - **Board with no lead:** zero alerts, digests, or owner notices for the leadless board; in a cross-board cycle
     touching one leadless board and one led board, the led board alerts with cross-board note while the leadless board
     gets no alert/notice, and `ants doctor` / `ants board blockers` report both on demand.
4. **Deduplication, atomic keeper batches/receipts, replacement, overflow, stage progression, cross-board routing, resolution, and reopen.**
   - Replay a circular-wait note on `sq-a.2` for a cycle through `sq-a.10`. Repair preserves the single note,
     and the evidence path starts at `sq-a.10`.
   - Repeated watch bursts + ticks + full lead daemon restart → `repeated_alerts_per_incident == 0`, preserved
     `episode_id`, `first_detected_at`, and `first_alerted_at`.
   - **Durable batch interruption & recoverable receiver handoff (asserting actual lead-visible prompts AND receipts):**
     - *Crash after `PrepareBlockerBatch` (`Prepared`), before `OwnWakes` publish:* restart reconciles the exact frozen
       `active_batch` (immutable `batch_id`/`items`) and delivers **1 lead-visible prompt** and **1 set of receipts**.
     - *Crash after `OwnWakes` publish, before `MarkBatchDispatched` (within `7d` and past `WAKE_DEDUP = 7d`):* restart
       reconciles the same immutable `batch_id` without regrouping; `TakeBlockerBatch` admits at most one
       `owner_message_id` and returns `BatchSuperseded` to any duplicate copy (`1` lead-visible prompt, `0` duplicate
       turns, atomic `SettleBlockerBatch` commit of all `{A, B}` routes in one CAS).
     - *Lost `TakeBlockerBatch` RPC response after keeper CAS committed `Accepted` / crash before harness turn:*
       redelivery of the owning `envelope.id` (`delivery/attempts.rs:131-145`) calls `TakeBlockerBatch`, receives
       `BatchAccepted` (`Resume`) with the keeper's authoritative `prompt_text`, delivers **1 lead-visible prompt**, and
       settles all receipts via `SettleBlockerBatch` (never `2` receipts and `0` turns).
     - *Held pre-prompt retry (`SignedOut` / `Limited` / `StartFailed` at `daemon/handling.rs:127-164`):* `active_batch`
       stays `Accepted { owner_message_id }` with zero premature receipts, refuses replacement (`LedgerChanged`),
       rechecks authority on retry, and delivers **1 lead-visible prompt** + settles receipts once the hold clears.
     - *Authority revoked before replay (`Resume`):* board loses lead / changes team during a hold → `TakeBlockerBatch`
       rechecks `leads::chain` and trims the revoked route from `prompt_text` (or clears `active_batch` with
       `BatchSuperseded` and `0` prompts / `0` receipts if none remain).
     - *Lost `SettleBlockerBatch` RPC response after harness turn / crash before JetStream ack:* redelivery gets
       `BatchSuperseded` and acks JetStream (**0 second prompts**, receipts intact).
     - *Stale duplicate copy (`msg2 != owner_message_id`, including past `WAKE_DEDUP = 7d`):* `BatchSuperseded` (**0
       second prompts**).
     - *Terminal bury / human withdrawal (`AbandonBlockerBatch`):* clears `Accepted` `active_batch` without false
       receipts so still-active routes cleanly replan.
   - **Serialized unread replacement vs receiver acceptance (`A` then `B`, BOTH race orders & failed replacement):**
     - *Order 1 (`PrepareBlockerBatch(B2)` wins first):* late `B1` calls `TakeBlockerBatch(B1, msg1)` → `BatchSuperseded`
       (`0` prompts, `0` receipts); `B2` prompts exact `[A, B]` once and settles both receipts atomically.
     - *Order 2 (`TakeBlockerBatch(B1, msg1)` wins first):* `PrepareBlockerBatch(B2, expected_active: Some(B1))` is
       refused (`LedgerChanged`); `B1` prompts exact `[A]` once and settles `A`; next pass replans `B2` with **`[B]`
       only** (`1` prompt for `[A]`, `1` prompt for `[B]`; never prompts `[A, B]` after `A` committed).
     - *Failed replacement (`withdraw(B1)` succeeds, `publish(B2)` fails / crash):* `B2` remains `Prepared` with
       `[A, B]`; next pass/restart reconciles and prompts `[A, B]` once (`0` lost coverage for `A` or `B`).
   - **Overflow burst beyond `MAX_LISTED = 20` (21-item burst):**
     - 21 active unreceipted routes arrive → `B1` renders and settles **only** the exact 20 routes (`R1..R20`), leaving
       `R21` unreceipted with `overflow_count = 1`; no churn while `B1` is full; once `B1` settles, next pass
       dispatches `B2` with `[R21]`, delivering all 21 routes once with bounded forward progress (`2` batches).
   - **TTL lease renewal past 30 days (both `Active` and `Unknown`):** advance injected NATS server clock across `7d`,
     `14d`, `21d`, `28d`, `35d` for unchanged `Active` and `Unknown` blockers with restarts before and after `30d` → CAS
     lease renewal fires every `7d` (`refreshed_at` updated, zero per-tick steady-state writes), `{me}.leads.blockers`
     survives past `RETENTION`, `repeated_alerts_per_incident == 0`, and original `first_detected_at` /
     `first_alerted_at` stay intact.
   - **Two Day-5 / Day-40 histories & newly assigned lead (including `Unknown` on Pass 1):** expire/delete
     `{me}.leads.blockers` (`NotFound`) and cold-start on Day 40 with a Day-5 blocker:
     - *History A (alerted Day 5, offline Day 6–40, tested for expiry during both `Active` and `Unknown`):* Pass 1 hits
       `Unknown` (`0` alerts), Pass 2 observes fresh Day-5 evidence → `TaskOp::ReadBlockerLedger` returns the lasting
       Day-5 `DeliveryReceipt` from `FORGE_CURSORS_BUCKET` → `0` repeated digests at the same tier, `0` duplicate owner
       `Tell`s, true `first_alerted_at == Day 5` preserved (never overwritten to Day 40); fresh affirmative clearance
       marks `Resolved`; reopening with a new `episode_id` alerts **once**.
     - *History B (lead offline Day 0–40, Day-5 event never alerted):* Pass 1 hits `Unknown` (`0` alerts,
       `first_alerted_at == None`), Pass 2 observes fresh Day-5 evidence → `ReadBlockerLedger` finds no receipt → alerts
       **once** with real `first_alerted_at == Day 40` and persists the durable receipt; subsequent restarts emit `0`
       duplicates.
     - *Newly assigned lead on Day 40:* team lead rotates from `lead_old` (receipted Day 5) to `lead_new` → no receipt
       in `blocker_ledger.<lead_new>` → `lead_new` alerts **once** with real `first_alerted_at == Day 40`.
     - *Keeper ledger read failure:* inject `ReadBlockerLedger` failure → fails closed (`Unknown { SourceReadFailed }`),
       `0` alerts until readable.
   - **Changed digest membership after session reset (Day 3, Day 8, Day 40):** deliver `{A, B}` (`SettleBlockerBatch`
     commits `A` and `B` atomically), wipe `{me}.leads.blockers`, resolve `B`, and restart with only `{A}` (tested
     within `WAKE_DEDUP = 7d`, at Day 8 past `WAKE_DEDUP`, and at Day 40 past `RETENTION`) → per-route receipt check
     before batching sees `A` already receipted → **`0` repeated digest wakes for `A`**; adding a new unreceipted `C`
     wakes once for `C` while keeping `A`'s original `first_alerted_at` and `repeated_alerts_per_incident == 0`.
   - **Stage progression without clearance (episode stability):**
     - *Case 3 (`OverdueWake`):* same `(task, fence, wake_id)` progresses `wake_not_queued -> wake_queued_undelivered
       -> wake_waiting_capacity -> wake_admitted_not_started` without `started_at` or `!wake_is_current` → `episode_id`
       is unchanged, evidence updates in place, **`0` repeated alerts** (across ticks, restarts, and session reset);
       fresh affirmative clearance (`started_at.is_some()` or `!wake_is_current`) marks `Resolved`; a new wake
       (`new wake_id` or `new fence`) opens a new `episode_id` and alerts **once**.
     - *Case 2 (`UnservedWorker`):* draining worker transitioning `healthy_heartbeat_not_accepting ->
       worker_held_or_offline` without fresh live/accepting clearance preserves `episode_id` (`0` repeated alerts);
       fresh live/accepting clearance resolves it; a subsequent new outage opens a new `episode_id` and alerts **once**.
   - **Multi-board, distinct-owner, shared-ancestor delivery:** two led boards (`board_a` owned by `owner_a`, `board_b`
     owned by `owner_b`) with distinct primary leads and a shared ancestor lead in one cross-board `WaitCycle`, where
     the leads observe the episode at different timestamps → all leads compute the exact same canonical `incident_id`
     and shared source-derived `episode_id`; scoped `Tell` IDs (`board`, `owner`, `incident_id`, `episode_id`) and
     durable keeper `OwnerTell` receipts deliver **exactly one** notice to `owner_a` and **exactly one** notice to
     `owner_b` (no stream-wide `Nats-Msg-Id` collision and no local `sent_tells` drop on the shared ancestor lead), with
     one delivery per intended route across retries, competing chain leads, and restarts.
   - Transient read outage and recovery while still blocked (`Active -> Unknown -> Active`) → zero extra alerts.
   - Fresh affirmative clearance → `Resolved` with `resolved_at` and `first_resumed_at`.
   - New failure after clearance → new `episode_id`, alerted once.
5. **Visibility, redaction, and authority.**
   - Untrusted task text omitted; secrets redacted; cross-board peer nodes redacted outside `chain()`; board
     reassignment drops delivery on re-check.
   - Zero unauthorized writes: `active_attempts <= 1`, no stolen live attempts, no cancelled healthy work, no
     auto-arm/approve/merge/retry.
6. **Footprint & cross-target checks.** `scripts/check.sh --footprint` (idle daemon stays below 10 MB private memory)
   and `cargo check -p ants-client --target wasm32-unknown-unknown`.

---

## Spec alignment (`riju`) and cross-task coordination

1. **Spec alignment with `riju` (PR #190, [docs/spec/tasks.md](../spec/tasks.md#stalls-and-the-leads-digest)).**
   - Spec PR #190 records `ants-w62`'s five blocker cases, multi-surface scope, fail-closed `Unknown` semantics, and
     no-forge rule (`ants-lxj`) as planned; `[clocks]` wake thresholds (5m/15m) and persisted dedup remain design detail
     here, and `NoticeKind::TaskBlocker` (`"task_blocker"`, `is_task() == true`, `needs_action() == true`) is confirmed
     for owner-level escalation of non-stall blockers so `NoticeKind::TaskStalled` keeps its exact `TaskState::Stalled`
     meaning.
   - `ants-h0p` spec check confirmed by `riju` against `docs/spec/tasks.md` at `62f5b5e3`: owner-tier escalation,
     non-empty lead chain requirement, human-only owner read (ending on ownership transfer, no assistant impersonation),
     dropping resolved receipts on Home, and zero new permissions all align with no spec changes needed; `ants-w62`
     planned marks remain until code lands.
2. **Scope tracking with `ganondorf` (`ants-w62` / `ants-ik7`).** `ants-w62`'s acceptance names all five cases while v1
   alerts on Cases 1–3 and keeps Cases 4–5 `NotApplicable` (no forge) or `Unknown(UnsupportedContract)` (with forge).
   Before `ants-w62` closes, `ganondorf` should either split Cases 4–5 into a follow-up task blocked by
   `hub-o6r`/`hub-ooe`/`hub-2f6` or keep `ants-w62` open until v2 lands.
3. **Coordinate `ants-q5y` (`ganondorf-daemon`).** Align on `wake_record_key` / `wake_index_key` exact-key storage in
   `ATTEMPTS_BUCKET` and `ColonyEntry.wake_telemetry` (`WakeTelemetry` + retained `started_at` receipts +
   `reconcile_attempts`/`reconciled_at` + `truncated`) so `MessageMark` `<ant>.msg.<uuid>` withdrawal CAS, `TaskDue`,
   and `Permissions::for_user()` stay completely untouched.
4. **Coordinate `ants-mr9` / `ants-mdu` (`ganondorf-daemon` / `ganondorf-cli`).** Consume `ColonyEntry.unserved` and
   `ants-mdu`'s typed readiness/drain fields as they land.
5. **Coordinate `hub-o6r` / `hub-ooe` / `hub-2f6` (`purah` / `daruk`).** Keep Cases 4 and 5 `NotApplicable` without a
   forge and `Unknown(UnsupportedContract)` with a forge in v1 until reviewed additive `ants-proto::forge` contracts
   land.
