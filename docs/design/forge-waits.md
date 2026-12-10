# Design: Task waits fired by bus-forge state

Design for [docs/spec/tasks.md](../spec/tasks.md#waits) (`hub-p95.5`, design ruling `hub-p95.5.1`), companion to
anthub's `docs/design/ants.md` ("Events", "State", "Waits"; settled in `anthub#48`, `anthub#49`, `anthub#56` at
`8ac5a6a7`, and `anthub#57` at `6b95ffb`).

## Problem and invariants

Before this change, `pull_request` and `ci_run` waits accept only GitHub and Forgejo URLs, polled every 5 minutes by
each ant daemon through the saved trails `pr-blocked` and `ci-run`. Tasks working on an anthub repository cannot park
on a pull request or check run, causing stuck waits and manual message handoffs, and reviews recorded on anthub do not
close the reviewer's review task.

This design adds native, event-driven `pull_request`, `ci_run`, and `review` waits over the colony NATS bus, governed
by six invariants:

1. **Zero HTTP or RPC calls from ants to any forge.** Ants never calls anthub's HTTP API, never sends NATS
   request-reply queries to anthub, carries no forge client/credentials/URL config, and has no SSRF surface. A worker
   behind a leaf node—or anthub being temporarily down—never breaks or blocks ants.
2. **Two planes on the bus (A1).** Current state for waits lives in KV `ants_forge_state` (`history: 1`, no TTL on
   open pull requests and running checks, 30-day per-message TTL on closed/landed/ended items); edge events for notices
   stay on the 7-day `ANTS_FORGE` stream (`anthub#48`/`#49`). One store cannot serve both: `max_age` drops quiet open
   pull requests, while `history: 1` drops bursts of comments and reviews.
3. **Keeper-side wait engine in `ants signer` (B1).** Wait evaluation, result-PR auto-close, review-task auto-close,
   and `ANTS_FORGE` thread notices all run in the task keeper (`crates/ants-daemon/src/tasks/keeper/forge.rs`). There
   are no per-ant forge consumers, no per-ant forge ACLs in `Permissions::for_user()`, no retirement consumer cleanup,
   and no race or double-wake between notices and waits.
4. **NATS server clock only.** Absent-key ("gone/pruned") decisions compare `meta.<source>.covered` (stamped by NATS on
   `clock.<source>` *before* the outbox-empty check) against the `WaitSet` entry's NATS server timestamp in
   `TASKS_BUCKET` and `meta.<source>`'s NATS entry age (`< 5m`). Anthub's clock and daemon clocks never meet.
5. **No wake storm on forge restart; restore moves cleanly.** Every `anthub serve` startup re-puts open/running keys
   and 30-day terminal keys with unchanged content. A new KV revision triggers *re-evaluation*, never an unconditional
   wake: a `pull_request` wait wakes only when the hash of its rendered state/blockers differs from the last state acted
   on. A database restore overwrites keys with the restored state (and purges orphan keys from the lost `source`); any
   changed content wakes affected waits, and keys from a non-active `source` are treated as absent immediately.
6. **One bus forge per colony bus (v0 limit).** Adding a second bus forge on the same colony bus is out of scope for
   v0 and would be a lockstep breaking change across ants and anthub. GitHub and Forgejo stay untouched on the ant
   daemon's `pr-blocked` and `ci-run` trails.

---

## Bus stores and ACLs (`ants-y7o`)

### KV bucket `ants_forge_state`

- Constant in `ants-proto`: `FORGE_STATE_BUCKET = "ants_forge_state"` (underlying JetStream stream
  `KV_ants_forge_state`).
- Provisioned by `ants init` (and `hub::Object::ForgeState` in `crates/ants-daemon/src/hub.rs` & `hub/configs.rs`):
  - `storage`: `StorageType::File`
  - `history`: `1` (one latest value per key)
  - `allow_direct`: `true` (O(1) point lookups)
  - `allow_rollup`: `true` (required for per-key KV purge via `KV-Operation: PURGE` + `Nats-Rollup: sub`)
  - `allow_message_ttl`: `true` (required for 30-day per-message `Nats-TTL` on terminal `pull.*` and `run.*` keys)
  - `deny_delete`: `true` (verify in authenticated tests that key-level `kv.purge(key)` works via rollup markers
    under `deny_delete: true` without granting `$JS.API.STREAM.PURGE`; if JetStream rejects KV purge markers under
    `deny_delete: true` on the pinned `nats-server`, set `deny_delete: false` while still withholding
    `$JS.API.STREAM.PURGE`).
  - `max_consumers`: `MAX_CONSUMERS` (consistent with other watched KV buckets).
- `ANTS_FORGE` (`ants#6`): remains 7-day file stream on `ants.forge.>`. No schema changes to `ANTS_FORGE` events.

### Permissions and leaf export

Because B1 evaluates waits in `ants signer`'s task keeper, ordinary ants need **no** forge permissions:

- **`Permissions::for_forge()`** (added to existing `ANTS_FORGE` publish + revocations/tasks/identities reads):
  - Publish `$KV.ants_forge_state.>` (put values, `clock.<source>`, `meta.<source>`, and key-level `KV-Operation: PURGE`
    / `DEL` markers on restore cleanup).
  - `$JS.API.DIRECT.GET.KV_ants_forge_state.>` (read `clock.<source>`'s NATS server timestamp immediately after put).
  - `$JS.API.STREAM.INFO.KV_ants_forge_state` and `ordered_consumer_subjects("KV_ants_forge_state")` (list/scan keys to
    purge stale keys of an older `source` on restore).
  - **No** `$JS.API.STREAM.PURGE`.
- **`Permissions::for_task_keeper()`**:
  - `$JS.API.STREAM.INFO.KV_ants_forge_state`, `$JS.API.DIRECT.GET.KV_ants_forge_state.>`, and
    `ordered_consumer_subjects("KV_ants_forge_state")` (ordered watch + direct gets).
- **`human_store_rights`**:
  - `$JS.API.STREAM.CREATE.KV_ants_forge_state`, `$JS.API.STREAM.INFO.KV_ants_forge_state`,
    `$JS.API.STREAM.UPDATE.KV_ants_forge_state`, `$JS.API.DIRECT.GET.KV_ants_forge_state.>` (for `ants init` and
    `ants doctor`).
- **`Permissions::for_user()` (ants)**: unchanged — **no** access to `ANTS_FORGE` or `KV_ants_forge_state`.
- **Leaf store service export (`crates/ants/src/auth/store.rs`)**: export `$KV.ants_forge_state.>` (alongside
  `$KV.>` / `$JS.API.*`) so a forge connected through a leaf node writes `ants_forge_state` transparently.
- **`PERMISSIONS_VERSION`**: bump once when `ants-y7o` lands after `ants#6` (pre-1.0: old credentials rejected cleanly;
  document rollout in `docs/auth.md`).

---

## Consumed wire contract (owned by anthub)

Ants defines no `ants-proto` types for forge payloads; `crates/ants-daemon/src/tasks/keeper/forge.rs` deserializes
plain JSON objects directly, ignoring unknown fields (`#[serde(default)]`, no `deny_unknown_fields`). Exact contract
lives in anthub's `docs/design/ants.md` ("Events" & "State"):

| KV key in `ants_forge_state` | Fields read by ants |
|---|---|
| `meta.<source>` | `base_url` (no trailing slash), `covered` (RFC 3339 UTC, NATS-clock watermark from `clock.<source>`) |
| `clock.<source>` | Written by anthub only to obtain a NATS server timestamp; ignored by ants wait evaluation |
| `pull.<repo>.<n>` | `source`, `at`, `base_url`, `repo`, `pull`, `url`, `head`, `task?`, `thread?`, `state` (`open` \| `closed` \| `landed`), `merge_sha?`, `blockers` (`[{kind, act, text}]`), `reviews` (`[{reviewer, verdict, sha, at, body?, truncated?}]`) |
| `run.<repo>.<run_id>` | `source`, `at`, `base_url`, `repo`, `run_id`, `url`, `pull?`, `name`, `sha`, `state` (`queued` \| `running` \| `success` \| `failure` \| `cancelled` \| `skipped`), `runner?`, `summary?`, `log_tail?` |

Validation on read (malformed entries are logged and ignored, never crashing the keeper):

- `<repo>` in a key is the plain repository name: the bucket is on the account's own bus, so, like the subjects
  `ants.forge.REPO.*`, a key never carries the account. Account and repository match `^[a-z0-9_-]+$`; `pull > 0`;
  `source` matches `^[A-Za-z0-9_-]+$`; `run_id` matches `^[A-Za-z0-9_-]+$`.
- Key matches payload: `pull.<repo>.<pull>` with `url == "{base_url}/{account}/{repo}#{pull}"`, and
  `run.<repo>.<run_id>` with `url == "{base_url}/{account}/{repo}/runs/{run_id}"`; the value's `repo` is `{repo}` or
  `{account}/{repo}`. The account is the one of the URL, so a wait on another account's pull request or run finds
  nothing under the key.
- `base_url` has `https://` or `http://` scheme, valid host, no trailing slash, no control/whitespace chars.
- All free-form text (`blockers[].text`, `reviews[].body`, `summary`, `log_tail`, `name`, `runner`) is treated as
  **untrusted data**, redacted via `Redactor`, control chars scrubbed, quoted when rendered, and bounded to
  `MAX_TASK_REASON`.

---

## URL classification and daemon boundary (`hub-p95.5.5`)

### Disjoint URL syntax

Ants distinguishes bus-forge URLs from GitHub and Forgejo syntactically, without hardcoding any hostname:

| Surface | GitHub | Forgejo | Bus forge (anthub) |
|---|---|---|---|
| Pull request (`PullRef`) | `https://github.com/OWNER/REPO/pull/N` | `https://HOST/OWNER/REPO/pulls/N` | `https://HOST/ACCOUNT/REPO#N` (`http` or `https`; `ACCOUNT` and `REPO` each matching `[a-z0-9_-]+`, `N > 0`) |
| Check run (`RunRef`) | `https://github.com/OWNER/REPO/actions/runs/ID` | `https://HOST/OWNER/REPO/actions/runs/N` | `https://HOST/ACCOUNT/REPO/runs/ID` (`http` or `https`; `ACCOUNT` and `REPO` each matching `[a-z0-9_-]+`, `ID` matching `[A-Za-z0-9_-]+`) |

The old single-segment forms `https://HOST/REPO#N` and `https://HOST/REPO/runs/ID` are not bus-forge URLs: no wait on
one is judged from the state.

The state keys are the plain repository's: `BASE/ACCOUNT/REPO#N` is `pull.REPO.N` and `BASE/ACCOUNT/REPO/runs/ID` is
`run.REPO.ID`, the account dropped because the bucket is the account's own bus, as in the subjects `ants.forge.REPO.*`.
A notice of the forge is of a wait's pull request when its `url` is that URL (`BASE/ACCOUNT/REPO#N`) and of a wait's
check run when its `repo` is `ACCOUNT/REPO`.

Canonicalization: lowercase scheme and host, strip trailing slash from origin, preserve `ACCOUNT`, `REPO`, `N`, and `ID`
verbatim.
`PullRef::parse` and `same(a, b)` in `crates/ants-daemon/src/tasks/waits/checker/pull_request.rs` gain a
`Forge::Bus` variant so:

- `mcp/tasks.rs` `link_result` accepts `https://HOST/ACCOUNT/REPO#N` for `task_wait(kind: "pull_request", result: true)` and
  `task_wait(kind: "review", pull_request: URL)`, recording `Link::PullRequest { url, number: Some(n) }`.
- `is_result(task, url)` and `waited_on(task, on)` match bus-forge PR URLs seamlessly (including `on: None` resolving to
  the task's latest linked result PR).

### Ant daemon `Checker` handoff

In `crates/ants-daemon/src/tasks/waits/checker.rs` (`pull_request.rs` and `ci_run.rs`):

- **`WaitKind::PullRequest`:** once `waited_on(&task, wait.wait.on.as_deref())` resolves to `PullRef { forge: Forge::Bus, .. }`,
  the daemon `Checker` returns `Look::Waits` (only its deadline check in `Checker::look` runs). It **never** calls
  `pr-blocked`, never requires `pr-blocked` to be saved, and never polls.
  - When `on` is `None` and no pull request is linked yet, `Checker` keeps following `wait.task.key()` in `TASKS_BUCKET`
    as today until a link appears.
- **`WaitKind::CiRun`:** when `RunRef::parse_bus(on)` matches `https://HOST/ACCOUNT/REPO/runs/ID`, `Checker` returns
  `Look::Waits` (deadline only) and **never** invokes `ci-run`.
- **`WaitKind::Review`:** unchanged. `Checker::on_review` watches `TASKS_BUCKET` for review children closing; when the
  keeper auto-closes a review child from `ants_forge_state`, `Checker::on_review` wakes the author immediately.
- **GitHub and Forgejo:** completely unchanged—still checked by `pr-blocked` and `ci-run` trails in `Checker`.

---

## Keeper wait engine (`hub-p95.5.4`)

All bus-forge wait evaluation lives in `crates/ants-daemon/src/tasks/keeper/forge.rs` inside `ants signer`, alongside
the existing `ANTS_FORGE` notice consumer (`forge-task-notices` from `ants#6`).

### Inputs and event loop

The keeper's forge subsystem runs inside `keeper::serve` with access to `Keeper` (`state`/`view` + `stores`) and drives
reconciliation from three triggers:

1. **`KV_ants_forge_state` watch (`watch_all`):** ordered KV watch delivering every put, delete, and purge on
   `meta.*`, `pull.*`, and `run.*` (ignoring `clock.*`). On watch drop/reconnect, re-open the watch and run a full
   reconciliation pass.
2. **Task-log notifications (from `Keeper`):** whenever the keeper appends `TaskChange::WaitSet` (for `PullRequest`,
   `CiRun`, or `Review`), `TaskChange::Linked` (new `Link::PullRequest`), or `TaskChange::ReviewAsked`, notify the
   forge wait loop (e.g., via a `tokio::sync::Notify`) so a newly created wait is evaluated immediately against the
   current KV cache without waiting for another forge change.
3. **`ANTS_FORGE` durable consumer (`forge-task-notices`):** existing edge stream for task links and thread notices.
   Acks each message **only after** persisting any resulting link, wait firing, task close, or thread notice.

### Active `source`, origin validation, and freshness

The keeper maintains an in-memory state cache populated from `KV_ants_forge_state`:

- **`metas: HashMap<String, MetaEntry>`** keyed by `<source>`, storing `{ base_url, covered: DateTime<Utc>, put_at: DateTime<Utc> }`
  where `put_at` is the JetStream KV entry's creation timestamp (`entry.created`, NATS server clock).
- **Active meta:** the entry in `metas` with the newest `put_at` (v0: one bus forge per colony bus).
- **Stale-source filtering:** any `pull.*` or `run.*` entry whose `value.source != active_meta.source` is treated as
  **absent** (removed/ignored by evaluators), so orphan keys from a pre-restore database are invisible to waits even
  before anthub finishes purging them.
- **Origin check:** when a bus-forge wait's `origin` does not match `active_meta.base_url` while `active_meta` is fresh
  (`nats_now - active_meta.put_at < 5m`), the wait fires `WaitOutcome::CannotFire` with
  `"{url} is not on this colony's forge ({base_url})"`. If no fresh `meta.<source>` exists yet (forge starting up or
  no forge on this colony), the wait pends until a fresh `meta.<source>` arrives or the wait's deadline fires.
- **Missing-key-means-gone rule (pruned or unknown PR/run):**
  - Let `wait_at` be the NATS server timestamp (`entry.created`) of the `WaitSet` record in `TASKS_BUCKET` (read from
    `TASKS_BUCKET` entry metadata when the keeper catches up, never from local wall clock).
  - Let `nats_now` be the current NATS server time (read from JetStream server info `$JS.API.INFO` / latest server
    entry timestamp when checking staleness).
  - When `pull.<repo>.<n>` or `run.<repo>.<run_id>` is absent (or belongs to a non-active `source`), it fires
    `WaitOutcome::CannotFire` **if and only if**:
    1. `active_meta` exists and `active_meta.base_url == wait_origin`,
    2. `active_meta.covered > wait_at` (every change committed before the wait had its keys written), AND
    3. `nats_now - active_meta.put_at < 5 minutes` (`meta.<source>` is fresh).
  - Otherwise, the wait stays **pending** and is re-checked whenever `meta.<source>` updates or the key arrives.

### Evaluating `pull_request` waits

For every task in `view.set` with a live attempt (`attempt.fence`) and an armed `WaitKind::PullRequest` whose resolved
URL (`waited_on(task, wait.on.as_deref())`) is a `PullRef::Bus` (`(origin, account, repo, number)`):

1. Look up `pull.<repo>.<number>` in the KV cache (treating non-active `source`, and a value of another account than the
   URL's, as absent).
2. **Absent:** apply the missing-key-means-gone rule above. If gone, append
   `TaskChange::WaitFired { outcome: WaitOutcome::CannotFire, output: Some("pull request {url} is no longer on the forge") }`.
3. **Present (`state == "landed"`):**
   - If `is_result(task, url) && !after_merge(&task.acceptance) && !lacks_trail(task)`:
     close the task `done` with no turn:
     `TaskChange::Closed { resolution: Resolution::Done, reason, verdict: None }` where `reason` is
     `"pull request {url} merged as commit {merge_sha}"` (or `"pull request {url} merged"` if `merge_sha` is absent).
   - Otherwise (not the task's result, acceptance asks for post-merge work, or attempt lacks a required trail):
     fire `WaitOutcome::Fired` with output `"{account}/{repo}#{number} is landed"` (plus merge SHA if present).
   - **Multi-PR safety:** result-PR auto-close runs **only** while the task holds an armed `WaitKind::PullRequest`
     resolving to `url` (same rule as GitHub/Forgejo in `pull_request.rs:291`). Landing one PR of a multi-PR task
     while the ant is building or waiting on another PR never closes the task prematurely.
4. **Present (`state == "closed"`):**
   - Fire `WaitOutcome::Fired` with output `"{account}/{repo}#{number} is closed"`.
5. **Present (`state == "open"`):**
   - Render deterministic output (same format as `pr-blocked`, scrubbed/redacted and bounded to `MAX_TASK_REASON`):
     - If `blockers.is_empty()`:
       - `rendered = "{account}/{repo}#{number} is ready to merge"`
       - `actionable = ["ready to merge"]`
     - Else:
       - `rendered = "{account}/{repo}#{number} is blocked:\n" + blockers.iter().map(|b| format!("- {}", scrub(&b.text))).join("\n")`
       - `actionable = blockers.iter().filter(|b| b.act).map(|b| scrub(&b.text)).collect()`
   - Compute content hash `H = SHA-256(state || "\0" || rendered)` (note: intentionally excludes volatile fields such
     as `at` or KV revision!).
   - Compare against keeper's in-memory baseline `seen_hash` for `(task_id, attempt.fence, wait_set_seq)`:
     - **First evaluation for this wait (no `seen_hash` yet, e.g., wait just set or after keeper restart):**
       - Check `last_told = told(history, attempt.fence, url)` (the output of the last `PullRequest` wait firing on `url`
         in this attempt, matching `pull_request.rs:180-203`).
       - If `!actionable.is_empty()` and `rendered != last_told.unwrap_or_default()` and any item in `actionable` is
         not already contained in `last_told.unwrap_or_default()` (`ants-r0ilb.45` "news on first check"):
         fire `WaitOutcome::Fired` with `output: Some(rendered)`!
       - Else: store `seen_hash = H` and stay parked.
     - **Subsequent evaluation (KV revision changed):**
       - If `H == seen_hash`: **do nothing** (absorbs anthub startup re-puts and unrelated field touches with zero
         wakes!).
       - If `H != seen_hash`: fire `WaitOutcome::Fired` with `output: Some(rendered)` (covers blocker changes, becoming
         ready, and restored DB states whose blockers differ!).

All keeper-initiated `WaitFired` and `Closed` changes are appended under `by: UserId::signer()`, `fence: Some(attempt.fence)`,
verifying the attempt is still live and the exact wait is still armed (compare-and-swap on `TASKS_BUCKET` just like
`link_forge`). Once `TASKS_BUCKET` accepts the change, the keeper updates `TASK_QUEUE_BUCKET` (`DueReason::WaitFired`
or deletes on close) and the ant's daemon dispatcher wakes the attempt on its thread—no model, no duplicate wake.

### Evaluating `ci_run` waits

For every task with a live attempt and an armed `WaitKind::CiRun` whose `on` parses as `RunRef::Bus`
(`(origin, account, repo, run_id)`):

1. Look up `run.<repo>.<run_id>` in the KV cache (treating non-active `source`, and a value of another account than
   the URL's, as absent).
2. **Absent:** apply the missing-key-means-gone rule above. If gone, fire
   `WaitOutcome::CannotFire` with `output: Some("check run {url} is no longer on the forge (pruned or unknown)")`.
3. **Present, non-terminal (`queued` or `running`):** stay parked.
4. **Present, terminal (`success`, `failure`, `cancelled`, or `skipped`):**
   - Format output matching `ci_run::told(state, detail)`:
     - `conclusion: {state}`
     - `{account}/{repo} run {run_id} ({name}): {state}` (plus runner, quoted summary, and quoted `log_tail` on `failure`, all
       redacted and bounded to `MAX_TASK_REASON`, labeled as untrusted data).
   - Fire `WaitOutcome::Fired` with that output under `attempt.fence`.

### Auto-closing `review` tasks

Whenever `pull.<repo>.<n>` is written (or during startup reconciliation), inspect `pull.reviews`:

For each review entry `{ reviewer, verdict, sha, at, body?, truncated? }`:

- Map `verdict`: `"approve"` → `ReviewVerdict::Approve`, `"changes"` → `ReviewVerdict::Changes` (ignore unknown
  verdicts).
- Find every open (`!task.state.is_closed()`) `TaskKind::Review` task in `view.set` where:
  1. `task.assignee` matches `reviewer` (`Assignee::Ant { ant }` or `Assignee::Human { human }` with `id == reviewer`),
  2. `task.review.pull_request` matches `pull.url` (canonicalized via `same`), and
  3. `task.review.head` matches `sha`: if `head` is `None`, any `sha` matches; if `head` is `Some(h)`, match exact
     case-insensitive equality or `sha.starts_with(h)` when `h.len() >= 7` (full SHAs recommended).
- Append `TaskChange::Closed { resolution: Resolution::Done, verdict: Some(verdict), reason }` with
  `by: UserId::signer()` and `fence: None` (keeper authoritative close, matching human/system closes so both human
  reviewers with no daemon and ant reviewers who reviewed directly on anthub close cleanly without tripping an ant-side
  MCP trail refusal; `reason` is `"approved on {url} at {sha}"` or `"changes requested on {url} at {sha}: {quoted_body}"`,
  redacted and bounded to `MAX_TASK_REASON`).
- Once `TASKS_BUCKET` records the closed review child, the author's daemon's existing `Checker::on_review` wakes the
  author's `WaitKind::Review` immediately with all review verdicts.

### Notice deduplication (zero double-wake with `ANTS_FORGE`)

Because `keeper/forge.rs` handles both `ANTS_FORGE` notices (`ants#6`) and `KV_ants_forge_state` waits in one process:

1. **Task already closed:** if `task.state.is_closed()` (e.g., result-PR `landed` already auto-closed it `done` with no
   turn), suppress the `ANTS_FORGE` thread notice completely.
2. **Task parked on a matching bus-forge wait:**
   - If the task has an armed `WaitKind::PullRequest` resolving to `event.url`: suppress `ANTS_FORGE` notices for
     `landed`, `closed`, `checks`, `ready`, `conflict`, `left_queue`, `pushed`, and `reviewed` (the wait firing or
     result-PR auto-close delivers the wake!). Keep delivering `commented` notices so plain discussion comments still
     reach the thread.
   - If the task has an armed `WaitKind::CiRun` whose `run_id` appears in a `checks` event: suppress that `checks`
     notice (the `ci_run` wait firing delivers the conclusion and log tail).
   - If the task has an armed `WaitKind::Review` for `event.url`: suppress `reviewed` notices for reviewers whose
     review task is tracked under this wait (`WaitKind::Review` fires once the round's verdicts settle).
3. **Not parked on a matching wait** (active task, or parked on something else such as a second PR): deliver
   `ANTS_FORGE` notices as `ants#6` already does.
4. **Ordering & acking:** `forge-task-notices` acks an `ANTS_FORGE` message only after any link, notice, or wait
   reconciliation triggered by it is durably written to JetStream.

### Keeper startup, reconnect, and failure handling

- **Startup / watch reconnect:** after `Keeper` catches up `TASKS_BUCKET`, read all current entries of
  `KV_ants_forge_state` (populating `metas`, `pulls`, `runs`), then run one full reconciliation pass over all open
  review tasks and all armed bus-forge waits before switching to incremental watch events.
- **No `ants_forge_state` bucket (colony without anthub or before `ants init`):** if `KV_ants_forge_state` does not
  exist, log at `debug` level and retry periodically (same as `ANTS_FORGE` in `ants#6`); colonies without anthub run
  with zero errors or overhead.
- **Keeper crash mid-firing:** every mutation uses compare-and-swap on `TASKS_BUCKET` and is idempotent—an already-fired
  wait or closed task is skipped cleanly on restart.

---

## Surfaces

| Surface | Behavior |
|---|---|
| **CLI (`ants init`, `ants task`, `ants board`, `ants auth`)** | `ants init` provisions `KV_ants_forge_state` alongside `ANTS_FORGE`. `ants task show` / `ants board show` render bus-forge PR (`BASE/ACCOUNT/REPO#N`) and run (`BASE/ACCOUNT/REPO/runs/ID`) links and waits unchanged. `ants auth` issues updated `PERMISSIONS_VERSION` credentials for `forge` and `signer` (keeper); no ant credential change required for waits themselves. |
| **`ants chat`** | Displays bus-forge PR/run links and wait status in board and task detail unchanged; no new slash commands. |
| **Web client (`ants-web`)** | Unchanged for waits; displays bus-forge links/waits from existing `Task` wire records (forge code views remain `hub-p95.6`/`hub-p95.7`). |
| **MCP (`task_wait`)** | Accepts `https://HOST/ACCOUNT/REPO#N` (`pull_request`, `result: true`, and `review.pull_request`) and `https://HOST/ACCOUNT/REPO/runs/ID` (`ci_run`). Update tool description in `crates/ants-daemon/src/mcp/tasks.rs`. |
| **Admin orders** | None. `ants init` creates `KV_ants_forge_state` and the keeper owns all `TASKS_BUCKET` writes. |
| **`ants doctor`** | When `ANTS_FORGE` exists, verify `KV_ants_forge_state` exists with expected stream flags (`allow_direct`, `allow_rollup`, `allow_message_ttl`). Warn if `meta.<source>` is present and stale (`> 5m`) while any task is parked on a bus-forge wait. Silent on colonies with no forge. |
| **Docs** | Update `docs/tasks.md` (Waits table listing anthub PR and run URLs, KV-backed, no trail/polling), `docs/architecture.md` (keeper forge wait engine and `ants_forge_state`), and `docs/auth.md` (`PERMISSIONS_VERSION` bump and `ants_forge_state` ACLs). |
| **`contrib/skills`** | Update `contrib/skills/ants-pr-watch/SKILL.md` to state that anthub pull requests and check runs use native `task_wait` over the bus with no `pr-blocked`/`ci-run` trail; keep both trails intact for GitHub and Forgejo. |
| **Product spec (`docs/spec`)** | [docs/spec/tasks.md](../spec/tasks.md#waits) already specifies event-driven waits on anthub pull requests, check runs, and reviews without trails or polling; `riju` can tighten the line *"reads what it waits on from anthub on reconnecting"* to *"reads current state from the bus"* (`ants_forge_state`, zero reads from anthub). No `bd spec` change needed (requirements moved to `docs/spec/` under `ants-lxj`/`ants-cfn`). |

---

## Build tasks (`hub-p95.5`)

1. **`ants-y7o`** (P1, `ganondorf`, `area: wire`, blocked by `hub-p95.4`): provision `KV_ants_forge_state`, update
   `for_forge()`, `for_task_keeper()`, `human_store_rights`, leaf store export, `PERMISSIONS_VERSION`, and authenticated
   ACL tests (including `kv.entry("clock.<source>")`, `kv.keys()`, and `kv.purge(key)` without `$JS.API.STREAM.PURGE`).
2. **`hub-p95.5.2`** (P1, `hudson`, `area: anthub`, blocked by `hub-p95.4`, gated on `ants-y7o`): anthub KV state
   publisher (`pull.*`, `run.*`, `clock.<source>` → `meta.<source>.covered`), 30-day startup/restore re-sync,
   orphan-source purge, and e2e tests.
3. **`hub-p95.5.3`** (P3, `hudson`, `area: anthub`): move `git.main_history` out of `notify_main_failure`'s transaction
   (non-blocking follow-up).
4. **`hub-p95.5.4`** (P0, `ganondorf-tasks`, `area: tasks`, blocked by `hub-p95.5.1` & `hub-p95.4`, depends on
   `ants-y7o`): keeper wait engine in `ants signer` (`pull_request`, `ci_run`, `review` auto-close, notice dedup,
   NATS-clock freshness, content-hash dedup, restart/restore reconciliation, real-JetStream e2e tests).
5. **`hub-p95.5.5`** (P1, `ganondorf-trails`, `area: trails`, blocked by `hub-p95.5.1` & `hub-p95.4`): bus-forge
   `PullRef`/`RunRef` parsing, `mcp/tasks.rs` `link_result` & tool docs, `Checker` bypass of `pr-blocked`/`ci-run` for
   bus-forge URLs (keeping GitHub/Forgejo trails intact), `ants doctor` check, `docs/tasks.md`, `docs/architecture.md`,
   and `contrib/skills/ants-pr-watch/SKILL.md`.

---

## As built (`hub-p95.5.4`)

The keeper's engine lives in `crates/ants-daemon/src/tasks/keeper/forge/` (`state.rs`: the cache of the bucket and the
server's clock, `waits.rs`: the judgments). Where it differs from the sections above:

- **The wait's time:** the wait's own NATS timestamp is approximated by the stored time of the last record of the task's
  key. A later append to the task only delays a `cannot_fire`, never brings it forward.
- **Watching:** the bucket's `watch` is a wake signal only; each pass reads the state again by batched direct gets
  (`DirectKv::entries_after`), so a missed or doubled delivery changes nothing. A pass also runs at each append of the
  keeper and every 60 s.
- **Dedup of content:** the hash of a wait's judgment is kept in memory per wait round; after a restart the first
  judgment wakes only for news the attempt was not told of, as the ant's own checker does.
- **`deny_delete`:** `true`; a purge of one key by rollup marker works with it and without `$JS.API.STREAM.PURGE`
  (authenticated test in `crates/ants/src/auth/tests/forge_state.rs`).
- **Not part of this task:** the ant daemon's `Checker` still treats a bus-forge URL as an unknown one (`hub-p95.5.5`
  moves it aside), and the `ants doctor` check for a stale `meta.<source>` while tasks are parked on bus-forge waits.
  The doctor's audit of the hub's stores covers the bucket's flags already.
