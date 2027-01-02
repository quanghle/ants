# Design: Task waits fired by bus-forge state

Design for [docs/spec/tasks.md](../spec/tasks.md#waits) and [docs/spec/README.md](../spec/README.md#principles)
(`hub-p95.5`, design ruling `hub-p95.5.1`, Principle 7 ruling `quang, 2026-12-10, ants-y7z`, merged in `#50`; sharing
contract cutover `ants-v0s` / `hub-zgr` in `#124`), with anthub's implementation side documented in anthub's
`docs/design/ants.md` ("Events", "State", "Waits"; `anthub#48`, `anthub#49`, `anthub#56` at `8ac5a6a7`, `anthub#57` at
`6b95ffb`, `anthub#74`, and `anthub#104` at `c9d7da5`).

## Problem and invariants

Before this change, `pull_request` and `ci_run` waits accept only GitHub and Forgejo URLs, polled every 5 minutes by
each ant daemon through the saved trails `pr-blocked` and `ci-run`. Tasks working on an anthub repository cannot park
on a pull request or check run, causing stuck waits and manual message handoffs, and reviews recorded on anthub do not
close the reviewer's review task.

This design adds native, event-driven `pull_request`, `ci_run`, and `review` waits over the colony NATS bus, governed
by seven invariants:

1. **Zero HTTP or RPC calls from ants to any forge.** Ants never calls anthub's HTTP API, never sends NATS
   request-reply queries to anthub, carries no forge client/credentials/URL config, and has no SSRF surface. A worker
   behind a leaf node—or anthub being temporarily down—never breaks or blocks ants.
2. **Two planes on the bus (A1).** Current state for waits lives in KV `ants_forge_state` (`history: 1`, no TTL on
   open pull requests and running checks, 30-day per-message TTL on closed/landed/ended items); edge events for notices
   stay on the 7-day `ANTS_FORGE` stream (`anthub#48`/`#49`). One store cannot serve both: `max_age` drops quiet open
   pull requests, while `history: 1` drops bursts of comments and reviews.
3. **Keeper-side wait engine in `ants signer` (B1).** Wait evaluation, result-PR auto-close, review-task auto-close,
   and `ANTS_FORGE` thread notices all run in the task keeper (`crates/ants-daemon/src/tasks/keeper/forge.rs` and
   `forge/`). There are no per-ant forge consumers, no per-ant forge ACLs in `Permissions::for_user()`, no retirement
   consumer cleanup, and no race or double-wake between notices and waits.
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
7. **Ants owns the bus-forge wire contract (`ants-proto`).** Per [Principle 7](../spec/README.md#principles) (`quang,
   2026-12-10, ants-y7z`, merged in `#50`), what a service puts on the bus for ants to read—both `ants_forge_state`
   entries and `ANTS_FORGE` events—is ants' contract, defined in `ants-proto` and implemented by anthub (or any other
   bus forge) at a pinned `ants-proto` release. Dependency stays strictly one-way (`anthub` depends on `ants-proto`;
   ants never depends on anthub). The state on the bus is anthub's published copy of what its API holds, while anthub's
   API stays the truth.

---

## Bus stores and ACLs (`ants-y7o`)

### KV bucket `ants_forge_state`

- Constant in `ants-proto`: `FORGE_STATE_BUCKET = "ants_forge_state"` (underlying JetStream stream
  `KV_ants_forge_state`).
- Provisioned by `ants init` (and `hub::Object::ForgeState` in `crates/ants-daemon/src/hub.rs` & `hub/configs.rs`):
  - `storage`: `StorageType::File`
  - `history`: `1` (one latest value per key)
  - `allow_direct`: `true` (O(1) point lookups)
  - `allow_rollup`: `true` (required for per-key KV purge via `KV-Operation: PURGE` + `Nats-Rollup: sub`; `deny_purge`
    must remain `false` because `nats-server` refuses rollups when `deny_purge` is set)
  - `allow_message_ttl`: `true` (required for 30-day per-message `Nats-TTL` on terminal `pull.*` and `run.*` keys)
  - `deny_delete`: `true` (key-level `kv.purge(key)` works via rollup markers under `deny_delete: true` without
    granting `$JS.API.STREAM.PURGE`; verified in authenticated tests)
  - `max_consumers`: `MAX_CONSUMERS` (consistent with other watched KV buckets).
- `ANTS_FORGE` (`ants#6`): remains a 7-day file stream on `ants.forge.>`. Its event payloads are likewise ants'
  contract under Principle 7 (`ants-y7z`), defined in `ants_proto::forge` (`ants-yfz`, see below).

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
  - `$JS.API.STREAM.INFO.KV_ants_forge_state`, `$JS.API.DIRECT.GET.KV_ants_forge_state` (batched direct get naming no
    subject), `$JS.API.DIRECT.GET.KV_ants_forge_state.>`, and `ordered_consumer_subjects("KV_ants_forge_state")`
    (ordered watch + direct gets).
- **`human_store_rights`**:
  - `$JS.API.STREAM.CREATE.KV_ants_forge_state`, `$JS.API.STREAM.INFO.KV_ants_forge_state`,
    `$JS.API.STREAM.UPDATE.KV_ants_forge_state`, `$JS.API.DIRECT.GET.KV_ants_forge_state.>` (for `ants init` and
    `ants doctor`).
- **`Permissions::for_user()` (ants)**: unchanged — **no** access to `ANTS_FORGE` or `KV_ants_forge_state`.
- **Leaf store service export (`crates/ants-operator/src/auth/store.rs`)**: the store account already exports `$KV.>`, so
  `$KV.ants_forge_state.>` crosses a leaf node transparently (verified in authenticated leaf-uplink tests).
- **`PERMISSIONS_VERSION`**: single cutover (`2 -> 3`) when `ants-y7o` lands (pre-1.0: old credentials rejected
  cleanly; rollout documented in `docs/auth.md`).

---

## Bus-forge wire contract (owned by ants in `ants-proto`)

Per [Principle 7](../spec/README.md#principles) (`quang, 2026-12-10, ants-y7z`, merged in `#50`), `ants_forge_state` is
**ants' contract** for any bus forge, defined in **`ants_proto::forge`** (re-exported from `ants-proto` beside
`FORGE_STATE_BUCKET`, `FORGE_STREAM`, `FORGE_EVENTS`, `FORGE_CURSORS_BUCKET`, and `FORGE_CONSUMER`). Anthub (or any
other bus forge) implements this contract by pinning a released version of `ants-proto` and serializing these types
onto the colony bus; anthub's `docs/design/ants.md` describes how anthub maps its database onto ants' contract.

### State types and KV keys (`ants_proto::forge`, tracked in `ants-snm`)

All state types implement `Serialize` and `Deserialize` with JSON wire-snapshot tests in
`crates/ants-proto/tests/wire_snapshots/`. Optional/defaultable fields carry `#[serde(default)]` without
`deny_unknown_fields`; breaking changes follow [Principle 8](../spec/README.md#principles) by cutting a new
`ants-proto` release that services pin explicitly.

| KV key in `ants_forge_state` | `ants-proto` type | Fields |
|---|---|---|
| `meta.<source>` | `ForgeMeta` | `base_url: String` (no trailing slash), `covered: DateTime<Utc>` (RFC 3339 UTC, NATS-clock watermark from `clock.<source>`), `account: String` (required, `is_name`: the account of the bus this forge serves), `boards_covered: Option<DateTime<Utc>>` (optional, omitted when `None`: NATS-clock watermark covering boards of other accounts), `ci_recurrence: Option<ForgeCiCapability>` (optional, omitted when absent) |
| `ci_recurrence.<account>.<repo>` | `ForgeCiRecurrence` | Versioned owner-account CI evidence for [Case 5](#ci-recurrence-snapshots-v1) |
| `clock.<source>` | *(opaque marker)* | Written by the forge only to obtain a NATS server timestamp; ignored by ants wait evaluation |
| `rename.<old>` | `ForgeRename` | `source`, `old`, `new` (strings). Both handles must be valid and distinct, and `old` must match the key. |
| `pull.<account>.<repo>.<n>` | `ForgePull` | `source: String`, `at: DateTime<Utc>`, `base_url: String`, `repo: String` (`ACCOUNT/REPO`), `pull: u64`, `url: String`, `head: String`, `author_member: Option<ForgeMember>`, `last_pusher: Option<ForgeMember>`, `task: Option<TaskId>`, `thread: Option<ThreadId>`, `state: ForgePullState` (`open` \| `closed` \| `landed`), `parent: Option<String>` (the required stack parent: a URL or `#N` in this repository), `merge_sha: Option<String>`, `blockers: Vec<ForgeBlocker>` (`{kind, act, text, detail?}`), `merge_readiness: Option<ForgeMergeReadiness>`, `reviews: Vec<ForgeReview>` (`{reviewer: ForgeMember, verdict: ForgeReviewVerdict, sha, at?, body?, truncated?}`) |
| `run.<account>.<repo>.<run_id>` | `ForgeRun` | `source: String`, `at: DateTime<Utc>`, `base_url: String`, `repo: String` (`ACCOUNT/REPO`), `run_id: String`, `url: String`, `pull: Option<u64>`, `name: String`, `sha: String`, `state: ForgeRunState` (`queued` \| `running` \| `success` \| `failure` \| `cancelled` \| `skipped`), `runner: Option<String>`, `summary: Option<String>`, `log_tail: Option<String>` |

`ForgePull.reviews` holds the latest effective verdict of every reviewer, uncut, in the same value as `head` and
`blockers`. An entry with verdict `changes` blocks the merge whatever its `sha`, until that reviewer's next verdict or
a dismissal, which removes the entry. The keeper relies on it to [ask those reviewers again](re-review.md).

The optional `ForgePull.review_status` is provider-owned approval evidence at the full current head (`40` or `64`
hex digits): `draft`, `approval_blocked`, `approved`, `changes_requested`, `lost_approval` and `approval_only`
are optional booleans; a malformed projection is isolated from the rest of the pull. The [first-review design](first-review.md)
uses it for live detection without changing the armed wait's existing lost-approval wake.

The review keeper uses the qualified `author_member` and `last_pusher` on the current pull: setting a review wait
needs it open, the keeper's follow-ups on a wait already set take it open or landed, as a pull request often merges
once approved, the wait then firing with the verdicts, and a review closing with its verdict, by `task_done` or a
review on the forge, reads them from it open, landed or closed. For the initial
head, publish the member who supplied that head as `last_pusher`. Publish both fields with the new head on each push.
Resolve account aliases from the active source before comparing members. A known member of another account excludes
no local user. If provenance for the colony forge is missing, the keeper refuses new review waits with a reason
that identifies the missing evidence: with no `last_pusher`, it asks for a new push of the head by a member. The
author, last pusher and task worker are all excluded from review.
A named alternate can take the primary's place only when the primary matches `author_member`. A primary excluded
solely as the last pusher or task worker requires a policy correction before the review wait can proceed.
The keeper rechecks armed review waits during its 60-second repair cycle. Ordinary pull and check waits continue
to read the same pull record.

When a review wait is armed, the keeper records the resolved pull request on the wait itself, in the same task-log
write as the requested head. The author's daemon reads that target from the task log to judge its review children;
it never reads forge state, even when the task links several pull requests. A review child of this round, at its
head, supplies the target, including when it names none after a link is removed. Otherwise the recorded target wins,
then the latest linked pull request. The keeper can reroute a round to an older linked pull request when a newer
probe closes unlanded.

For an Anthub rollout, verify that the deployed forge publishes both members on existing open pulls and new pushes
before upgrading the signer. Inventory named rules on each board with `ants board list --json` and `ants board show PREFIX --json`.
For Solid Squid, apply `--review design=ant:impa,ant:zelda --review code=team:solid-squid` when the colony
operator approves the policy. The board command replaces the full review policy. On authorized fixtures, verify
the normal Impa route, the Zelda alternate for an Impa-authored PR, and a separate code reviewer.
Verify refusal when Impa only pushed another member's PR and when Zelda pushed an Impa-authored PR. Coordinate the matching Anthub approval rule through the rollout task. The board routes work and the
forge enforces its own merge rules.

The optional `merge_readiness` object records current merge evidence independently of blockers and reviews.

- `eligibility` is `eligible`, `ineligible` or `unknown` under current merge gates. Eligibility grants no queue admission.
- `arm` is `queued` (including parked), `armed`, `unarmed` or `unknown`.
- Optional `unarmed_reason` applies only to `unarmed`. Values are `cancelled` (explicit member cancellation, no
  actor inference), `human_author`, `auto_arm_off`, `predates_auto_arm`, `disarmed` (affirmatively proven) or `unknown`.
- Only an eligible, unarmed pull can carry `episode`, an object with an opaque nonempty string `id` free of control
  characters, exact `head` equal to the pull head and optional RFC3339 UTC NATS timestamp `since`. Absence of an episode makes
  no continuity claim. Without an anchor, count only from a separately persisted keeper NATS observation
  for the same identity. Anthub v1 emits anchored episodes only. Never backdate from pull `at` or events.

Use `ForgePull::readiness()` after normal key and origin validation. Missing, malformed or contradictory
readiness and terminal pulls yield no usable signal. A future enum value decodes to `unknown` in its own field.
An unknown field supplies no evidence for that field and can neither alert nor clear on its own. For example,
an unknown reason preserves an otherwise valid episode, and unknown eligibility preserves an affirmative arm state.
Ordinary pull checks, reviews, waits and ANTS_FORGE events remain unchanged.

Use only the latest authorized KV value under active meta with NATS age in `[0, 5m)`.
Scope continuity to active source, validated origin, qualified repository, pull number, exact head, episode ID
and bus visibility. Restart on identity change or a gap without proven continuity. Bound elapsed time by
`covered` and, for foreign repositories tracked through boards, also by `boards_covered`. Missing applicable
coverage or an anchor beyond coverage gives no elapsed evidence. No detector authority or policy changes.

Supporting enums and helpers exported by `ants_proto::forge`:

- `ForgeMember` (`<account>/<member>`, serialized as string, no bare form—a forge omits `actor` for server actions;
  validated via `is_name(account)` and `UserId(member)`), with `account()`, `member()`, and
  `local_if(account: &str) -> Option<&UserId>` so local `UserId` matching is always scoped to the bus's own account.
- `ForgePullState` (`Open`, `Closed`, `Landed`, `snake_case`)
- `ForgeBlocker` (`kind: String`, `act: bool`, `text: String`, `detail: Option<String>`, serde default and skipped when absent)
- `ForgeReviewVerdict` (`Approve`, `Changes`, `#[serde(other)] Other`, `snake_case`; maps `Approve`/`Changes` to
  `ReviewVerdict`, ignoring unknown verdicts rather than failing deserialization of `ForgePull`)
- `ForgeRunState` (`Queued`, `Running`, `Success`, `Failure`, `Cancelled`, `Skipped`, `snake_case`).
- **Key constructors and parsers:** `ForgeKey::{meta(source), clock(source), rename(old), pull(account, repo, n), run(account, repo, run_id), ci_recurrence(account, repo)}`,
  `ForgeKey::parse` (parsed by position so keyword-named accounts/repos round-trip) and `Display`;
  `ForgeKey::read(bytes)` reads and checks a value under its key, `ForgeValue::check(&key)` checks one in hand.
- **Bus-forge URL parsers and formatters:** `ForgePullUrl` (`https://HOST/ACCOUNT/REPO#N`, `.key()` →
  `pull.<account>.<repo>.<n>`) and `ForgeRunUrl` (`https://HOST/ACCOUNT/REPO/runs/ID`, `.key()` →
  `run.<account>.<repo>.<run_id>`), shared by `ants-daemon` (`Checker` and `keeper/forge`) and bus forges (`anthub`).

### CI recurrence snapshots v1

[Case 5](colony-blockers.md#case-5-v1-notapplicable-without-forge--unknown-with-forge--plane-b-keeper-boundary-recurring-ci-failures-outside-a-change-recurringcifailure)
uses the owner-account key `ci_recurrence.<account>.<repo>` in `ants_forge_state`. The active
`ForgeMeta` can announce `ci_recurrence: {schema_version: 1, generation}`. A generation is a positive
integer counter durable per source across restarts. A collector reset or live cutover advances it.
Absent, malformed or unsupported capabilities leave existing meta, pull and run reads usable.

- **Envelope.** The snapshot carries `schema_version`, `generation`, `source`, `base_url`, `repo`,
  `at`, `window_start`, `window_end`, `completeness`, optional `reason`, `groups_truncated`, and
  `groups`. The key and `repo` must agree. The capture window is `[window_start, window_end)` in UTC,
  with `window_start < window_end <= at`. Capture starts at or after the explicit live cutover, with no
  historical backfill. `completeness` is `complete`, `incomplete`, or `unknown`. Partial collection,
  missing expected coverage and lost classification that could change the counts require incomplete or
  unknown. An overflow that requires dropping groups sets `groups_truncated`.
- **Bounds.** The entire encoded value is at most 128 KiB, including additive fields. It contains at most
  128 distinct groups and four representatives per group. Check, variant, runner, source and run ID are
  limited to 128 UTF-8 bytes, test ID and reason to 512, qualified repo to 257, base URL to 512 and run
  URL to 1024. Text is untrusted, nonblank and free of control characters. Raw logs are excluded.
  Unknown fields are ignored. An unsupported schema or unknown enum value invalidates this snapshot.
- **Group identity and counts.** A group carries `check`, `test_id`, optional `variant`, numeric `shard`,
  and `signal` (`test_failure` or `budget_overrun`). A budget group additionally carries
  `budget: {limit_us, comparison}`, an exact positive integer in microseconds with `lt` or `le`.
  The forge counts distinct canonical initial executions and matching failures as `executed_samples`
  and `failed_samples`. A budget sample needs an actual comparable case measurement for that exact
  budget. File duration and aggregate check status cannot supply it. Use accepted, scoped live finish
  claims and durable expected coverage and group identities. Determine rerun intent at queue time.
  Count excluded observations separately in `exclusions` under `infrastructure`, `manual_retry`,
  `automatic_retry`, `reused`, `unmeasured`, and `unknown`. Representative sampling does not
  change the counts.
- **Occurrence and order.** `first_failure`, `last_failure`, `first_pass`, and `last_pass` describe
  extrema by forge-assigned `execution_order`. Each position carries that positive integer and
  `ended_at`. Sample counts must fit the distinct orders of both outcomes, including extrema and representatives.
  End times must fall in the capture window. They can tie or arrive out of order.
  A representative adds `run_id`, `attempt` (1 for an initial execution), `origin`
  (`trial`, `merge_queue`, or `main`), optional `pull`, `lineage` (`independent_exclusive`, `other`,
  or `unknown`), `runner`, `head`, `tested_sha`, and `outcome` (`pass` or `fail`). Revisions
  are full lowercase Git SHAs. A budget representative carries `measurement: {kind: "duration",
  elapsed_us}`, whose integer duration agrees with its outcome. Test-failure representatives omit
  `measurement`. Any representative can carry a canonical
  `run_url` for an attested live run with matching origin, repo, ID, tested SHA and pull association.
  Verify the live run reference independently of cohort lineage. Omit expired or unverified references.
  Anthub owns generation-checked log reads.
- **Witnesses.** Optional `independent_failure_witnesses` is a pair of zero-based indices into the
  representatives. Both rows must be distinct canonical failures from different known independent,
  nonstacked pulls. Each tested SHA must belong exclusively to that pull across the full cohort.
  The forge attests this with `independent_exclusive`. The decoder rejects conflicting representatives.
  Main and speculative rows whose lineage is uncertain can contribute to counts when canonical
  and comparable. They cannot witness independence.
- **Coverage.** Match the snapshot to the active source's origin, owner account, capability and
  generation. V1 requires the key account to equal `meta.account`. Evaluation requires an authorized
  led-board mapping, meta stored less than five minutes ago by the NATS clock, and
  `entry_put_at < meta.covered`. Reserve `foreign_board_watermark` and `meta.boards_covered` for
  revisions that extend evaluation to foreign boards. Keep the scoped snapshot watermark across
  restarts. Allow repeated evaluation of the same generation, put time and window end. Reject older
  puts, conflicting equal-time watermarks, generation rollback and window regression within a generation.
  Apply a cutover bound only when an explicit bound on the forge capture clock is available. Use
  NATS put age when applying a keeper-side snapshot expiry. `at` and the window bounds remain on
  the forge capture clock.
- **Meaning.** A complete, covered, untruncated group with both witnesses can establish recurrence.
  Affirmative clearance requires the tracked exact group with positive executed samples, zero failures,
  and a comparable canonical passing representative later by execution order than the last confirmed
  failure in the same generation. Missing, stale, invalid, quiet, omitted, expired, incomplete or
  truncated evidence is Unknown and cannot open or clear an incident. A colony without a forge is
  NotApplicable.

Shared producer and keeper fixtures live in
[`crates/ants-proto/tests/fixtures/forge-ci-recurrence/`](../../crates/ants-proto/tests/fixtures/forge-ci-recurrence).
`two-witnesses.json` and `affirmative-clearance.json` are synthetic live evidence. `meta-v1.json`
announces their capability. `pinned-incomplete.json` carries fixture-only provenance from Solid Squid
#233 and #240 (hub-2f6). The #233 case overran at 118.6 ms against a strict 100 ms limit. Its exact end
and accepted initial-execution claim are unavailable. The #240 Chromium file passed ten tests in
795 ms, with no comparable case duration. Neither observation qualifies for the live denominator or
for a witness.

This wire change is consumed by the Anthub producer in hub-evx and the keeper in ants-w62. There is
no direct CLI, chat, web, MCP, admin, doctor or agent-skill surface for the snapshot. The design here
documents the contract for those implementations.

### Validation rules (`ants_proto::forge`, enforced on read)

`ForgeMeta::check`, `ForgeRename::check`, `ForgePull::check`, and `ForgeRun::check` validate entries against their KV key (malformed entries
are logged and ignored by the keeper, never crashing it):

- Keys carry both `<account>` and `<repo>` (`pull.<account>.<repo>.<n>`, `run.<account>.<repo>.<run_id>`), matching
  `ants.forge.<account>.<repo>.*`: the bucket is the bus's, shared by the accounts of the forge (including mirrored
  foreign pull requests and runs tracked by local boards, `hub-zgr`). `account` and `repo` each match `^[a-z0-9_-]+$`;
  `pull > 0`; `source` matches `^[A-Za-z0-9_-]+$`; `run_id` matches `^[A-Za-z0-9_-]+$`.
- `ForgeMeta::check(source)` validates `source` (`is_source`), `account` (`is_name`), and `base_url` (`origin_ok`).
- Key matches payload: `pull.<account>.<repo>.<pull>` with `url == "{base_url}/{account}/{repo}#{pull}"`, and
  `run.<account>.<repo>.<run_id>` with `url == "{base_url}/{account}/{repo}/runs/{run_id}"`; payload `repo` is strictly
  `{account}/{repo}` matching the key's `<account>` and `<repo>` (no plain-`REPO` fallback).
- `base_url` has `https://` or `http://` scheme, valid host (no `@`, `/`, `?`, `#`, `\`, control, or whitespace chars;
  `github.com` and `www.github.com` excluded as bus-forge hosts), and no trailing slash.
- A key is canonical: `pull.<account>.<repo>.<n>` has no sign or leading zero in `n`, and a wait URL's number has none
  either.
- All free-form text (`blockers[].text`, `reviews[].body`, `summary`, `log_tail`, `name`, `runner`) is treated as
  **untrusted data**, redacted via `Redactor`, control chars scrubbed, quoted when rendered, and bounded to
  `MAX_TASK_REASON`.

### `ANTS_FORGE` event payloads (`ants-yfz`, cutover in `ants-v0s`)

The `ANTS_FORGE` edge event payloads from `ants#6` are ants' contract under Principle 7 (`ants-y7z`), defined in
`ants_proto::forge` beside the state types (`crates/ants-proto/src/forge/event.rs`):

- **`ForgeSubject`:** `ants.forge.<account>.<repo>.main` and `ants.forge.<account>.<repo>.pull.<n>`, built by
  `ForgeSubject::main(account, repo)` and `ForgeSubject::pull(account, repo, n)` and parsed by position with
  `ForgeSubject::parse`. Both `account` and `repo` match `[a-z0-9_-]+`; `n` is above zero, with no leading zero.
- **`ForgeEvent`:** the JSON payload, `Serialize` and `Deserialize`: `id`, `source`, `sequence`, `base_url`, `url`,
  `repo`, and optional `pull`, `task`, `thread`, `actor: Option<ForgeMember>` (omitted for server actions), then the
  change flattened. `repo` is strictly `ACCOUNT/REPO` (`account_repo()`; plain-`REPO` fallback removed).
- **`ForgeChange`**, tagged by `kind`: `opened`, `pushed`, `closed` (`branch`, `author: ForgeMember`), `reviewed`
  (`reviewer: ForgeMember`, `verdict` as `ForgeReviewVerdict`, optional `body`), `commented` (`author: ForgeMember`,
  `body`), `checks` (`checks`: `ForgeCheck` with `name`, `state`, optional `runner`, `summary`, `log_tail`, `run_id`),
  `armed`, `queued`, `left_queue` (`reason`), `landed` (optional `head`, `merge_sha`), `conflict`, `ready`, `urgent`
  (`on`: the repository's owner, the event's `actor`, marked the pull request urgent in the merge queue, or took the
  mark off). A reader ignores a kind and a field it does not know.
- **Validation (`ForgeEvent::check`, `ForgeEvent::read`):** the id is the message's `Nats-Msg-Id` and has no whitespace
  or control character; the source is a state-contract source; the sequence is above zero; the subject is
  `ants.forge.<account>.<repo>.main` or `ants.forge.<account>.<repo>.pull.<n>` matching `repo` (`ACCOUNT/REPO`) and
  `pull`; `base_url` is an origin of a bus forge and `url` is `BASE_URL/ACCOUNT/REPO` (with `#N` for a pull request); a
  `thread` is only on a pull request's event, and on an `opened`, `pushed` or `closed` event the branch is
  `ants/<author.member()>/<thread>`. An event that does not pass is dropped by the keeper with a warning.
- **Wire snapshots:** one per kind plus `forge_meta` / `forge_meta_bare` in `crates/ants-proto/tests/wire_snapshots/forge.rs`.

`keeper/forge.rs` reads these types and only decides what a task's thread is told of them. The companion task for
`hudson` is to serialize `ants_proto::forge::ForgeEvent` in `anthub`'s event publisher at a pinned `ants-proto` release
instead of its own structs (`anthub#48`/`#49`/`#63`).

---

## URL classification and daemon boundary (`hub-p95.5.5`)

### Disjoint URL syntax

Ants distinguishes bus-forge URLs from GitHub and Forgejo syntactically, without hardcoding any hostname (defined as
part of ants' contract in `ants_proto::forge`, excluding `github.com` and `www.github.com`):

| Surface | GitHub | Forgejo | Bus forge (anthub) |
|---|---|---|---|
| Pull request (`PullRef`) | `https://github.com/OWNER/REPO/pull/N` | `https://HOST/OWNER/REPO/pulls/N` | `https://HOST/ACCOUNT/REPO#N` (`http` or `https`, host not `github.com`/`www.github.com`; `ACCOUNT` and `REPO` each matching `[a-z0-9_-]+`, `N > 0`) |
| Check run (`RunRef`) | `https://github.com/OWNER/REPO/actions/runs/ID` | `https://HOST/OWNER/REPO/actions/runs/N` | `https://HOST/ACCOUNT/REPO/runs/ID` (`http` or `https`, host not `github.com`/`www.github.com`; `ACCOUNT` and `REPO` each matching `[a-z0-9_-]+`, `ID` matching `[A-Za-z0-9_-]+`) |

The legacy single-segment forms `https://HOST/REPO#N` and `https://HOST/REPO/runs/ID` are refused (not bus-forge URLs;
no wait on one is judged from `ants_forge_state`).

State keys carry both account and repository uniformly (matching `ants.forge.<account>.<repo>.*`):
`BASE/ACCOUNT/REPO#N` maps to `pull.<account>.<repo>.<n>` and `BASE/ACCOUNT/REPO/runs/ID` maps to
`run.<account>.<repo>.<run_id>`, keeping repositories of the same name across different accounts disjoint. A notice from
`ANTS_FORGE` matches a pull-request wait when its `url` equals `BASE/ACCOUNT/REPO#N`, and a check-run wait when its
`repo` equals `ACCOUNT/REPO`.

For PR and CI waits, result links, review tasks and duplicate notice suppression, resolve the account through live
`rename.<old>` keys from the active source. Keep the original URLs on tasks. Follow at most eight renames and fall
back to the original account for a cycle or longer chain. Reconcile cached aliases against live keys on refresh
because TTL expiry can remove a key without a delete marker. Purge or expiry ends forwarding for that handle.

For `ANTS_FORGE` events, match existing links by origin, resolved account, repository and pull number before
authorizing a new link. Record a landing at the saved URL. For events in flight during a colony account rename,
resolve the author, actor and reviewer accounts before comparing against the announced bus account. This preserves
link authorization and suppresses self-notices and duplicate reviews during the cutover.

Canonicalization: lowercase scheme and host, strip trailing slash from origin, preserve `ACCOUNT`, `REPO`, `N`, and
`ID` verbatim. `PullRef::parse` and `same(a, b)` in `crates/ants-daemon/src/tasks/waits/checker/pull_request.rs` gain
a `Forge::Bus` variant so:

- `mcp/tasks.rs` `link_result` accepts `https://HOST/ACCOUNT/REPO#N` for `task_wait(kind: "pull_request", result: true)`
  and `task_wait(kind: "review", pull_request: URL)`, recording `Link::PullRequest { url, number: Some(n) }`.
- `is_result(task, url)` and `waited_on(task, on)` match bus-forge PR URLs seamlessly (including `on: None` resolving to
  the task's latest linked result PR).

### Stored form of the forge's pull request links (`ants-0rn`)

Before the keeper has read an announcement, a forge pull request can only be linked by its page,
`BASE/ACCOUNT/REPO/pulls/N`, which the ant daemon takes for a Forgejo page. The worktree sweeper runs on the ant's own
credentials, so it can't read `ants_forge_state` (the keeper, the forge and humans hold that, and it stays so). It
would send such a link to `pr-blocked`, which fails against the bus forge, and keep the worktree for good. Instead,
the keeper stores every such link in the form it stores itself, so a task proves its landed pull requests from its
links alone:

- **Change on the wire:** `TaskChange::LinkReplaced { from, to }` (`link_replaced`) replaces the link equal to `from`
  where it stands by `to`. Both are pull request links of the same `number`, and no other link already covers `to`;
  otherwise it is refused `invalid`. Only the keeper makes it (`Rights` refuses it for everyone else, humans too). Like
  `linked` and `unlinked`, it applies to closed tasks. It is not offered on the CLI or MCP surfaces.
- **Why in place:** the task's result is its last pull request link (`Task::unlanded_result`). A rewrite done as
  `unlinked` plus `linked` would move the link to the end, and keeping the order that way takes a signed event for
  each later link, so a pass stopped partway (a race, a refusal, the keeper dying) loses links or changes the result.
  With `link_replaced`, every change leaves the task whole and consistent.
- **Reconciliation (`Engine::reconcile`, in each pass before judging):** while a forge is announced, for each task,
  closed ones too, sign one `repair` at a time from the current links, until there is none. Each pull request on the
  announced origin (`canonical::linked_pull`, origin equal to `meta.base_url`) ends up linked once, in the form
  `BASE/ACCOUNT/REPO#N`, at the place of its last link, with the merge of a landed one recorded:
  - linked more than once: the merge is first recorded on the last link if only an earlier one has it, then the
    first link is unlinked;
  - linked once in another form: `link_replaced` to the stored form, with the merge;
  - linked once in the stored form: the merge from `ants_forge_state` (account renames resolved) is recorded in
    place, as `landing()` does.
  The merge is taken whole from one source, never combined from two. It is the landing in `ants_forge_state`, unless
  that landing has no head and a recorded merge has one: then the recorded merge is kept as it is, with its own merge
  SHA or none, and the forge's merge SHA is not added to it. Without a known landing in the forge state, it is the
  best recorded merge, preferring one with a head. Links on other hosts are left alone. A pass over reconciled links
  writes nothing.
- **Failures:** `Raced` ends the reconciliation and the pass judges no wait, because its view is stale. The next pass
  picks up from what is stored. `Refused` logs a warning naming the task, the change and why, and stops that task's
  repairs for the pass; the other tasks are repaired and waits are judged as usual. A refusal at every pass is a fault
  of `repair`, found from that warning.
- **Sweeper:** unchanged. To verify commits against a landed pull request, the sweeper needs the head recorded
  with the merge on the task or in local worktree state. Without that head, the pull request cannot prove the
  commits landed. A bus-form link never reaches `pr-blocked`.

### Ant daemon `Checker` handoff

In `crates/ants-daemon/src/tasks/waits/checker.rs` (`pull_request.rs` and `ci_run.rs`):

- **`WaitKind::PullRequest`:** once `waited_on(&task, wait.wait.on.as_deref())` resolves to
  `PullRef { forge: Forge::Bus, .. }`, the daemon `Checker` returns `Look::Waits` (only its deadline check in
  `Checker::look` runs). It **never** calls `pr-blocked`, never requires `pr-blocked` to be saved, and never polls.
  - When `on` is `None` and no pull request is linked yet, `Checker` keeps following `wait.task.key()` in `TASKS_BUCKET`
    as today until a link appears.
- **`WaitKind::CiRun`:** when `RunRef::parse_bus(on)` matches `https://HOST/ACCOUNT/REPO/runs/ID`, `Checker` returns
  `Look::Waits` (deadline only) and **never** invokes `ci-run`.
- **`WaitKind::Review`:** `Checker::on_review` watches `TASKS_BUCKET` for review children closing, never reading
  `ants_forge_state`. The keeper alone resolves the target from forge state when several pull requests are linked and
  records it on the wait in the same write that arms it. A review child of the wait's round and head overrides that
  target, including when it names no pull request; without a current child the checker uses the recorded target, then
  the latest link. When the keeper auto-closes a child from forge state, `Checker::on_review` wakes the author
  immediately.
- **GitHub and Forgejo:** completely unchanged—still checked by `pr-blocked` and `ci-run` trails in `Checker`.

---

## Keeper wait engine (`hub-p95.5.4`)

All bus-forge wait evaluation lives in `crates/ants-daemon/src/tasks/keeper/forge.rs` (and submodules under `forge/`)
inside `ants signer`, alongside the existing `ANTS_FORGE` notice consumer (`forge-task-notices` from `ants#6`).

### Inputs and event loop

The keeper's forge subsystem runs inside `keeper::serve` with access to `Keeper`'s stores and drives
reconciliation from three triggers. The forge pass and periodic repair keep their own incremental task-log views;
neither holds the keeper's decision lock while reading stores or judging waits. Task writes still expect the whole
log and their key's last sequence, and queue writers serialize after catching up. The periodic repair yields to task
requests and reads while it waits for stores. A raced judgment is retried from the log rather than blocking task answers.
The lock order is `state` or `repair` before `queue`; never await a lock while a future that can hold `queue` is not
being polled. The bus service polls its request/read loop and its periodic repair loop independently. The repair loop
recomputes its wake after each repair and observes stored deferrals separately from forge notifications.
The forge state's lock is innermost: it may be taken while holding `state` or `repair`, and no other lock is taken under it.

1. **`KV_ants_forge_state` watch (`watch_all`):** ordered KV watch delivering every put, delete, and purge on
   `meta.*`, `rename.*`, `pull.*`, and `run.*` (ignoring `clock.*`). On watch drop/reconnect, re-open the watch and run a full
   reconciliation pass.
2. **Task-log notifications (from `Keeper`):** whenever the keeper appends `TaskChange::WaitSet` (for `PullRequest`,
   `CiRun`, or `Review`), `TaskChange::Linked` (new `Link::PullRequest`), or `TaskChange::ReviewAsked`, notify the
   forge wait loop (e.g., via a `tokio::sync::Notify`) so a newly created wait is evaluated immediately against the
   current KV cache without waiting for another forge change.
3. **`ANTS_FORGE` durable consumer (`forge-task-notices`):** existing edge stream for task links and thread notices.
   Acks each message **only after** persisting any resulting link, wait firing, task close, or thread notice.

### Active `source`, origin validation, and freshness

The keeper maintains an in-memory state cache populated from `KV_ants_forge_state`:

- **`metas: BTreeMap<String, Meta>`** keyed by `<source>`, storing
  `{ base_url, covered: DateTime<Utc>, account: String, boards_covered: Option<DateTime<Utc>>, put_at: DateTime<Utc> }`
  where `put_at` is the JetStream KV entry's creation timestamp (`entry.created`, NATS server clock). `pulls` is indexed
  by `(account, repo, number)` and `runs` by `(account, repo, run_id)`.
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
  - Let `nats_now` be the current NATS server time (read from JetStream server info `$JS.API.STREAM.INFO` / latest
    server entry timestamp when checking staleness).
  - When `pull.<account>.<repo>.<n>` or `run.<account>.<repo>.<run_id>` is absent (or belongs to a non-active
    `source`), it fires `WaitOutcome::CannotFire` **if and only if**:
    1. `active_meta` exists and `active_meta.base_url == wait_origin`,
    2. `active_meta.covered > wait_at` (every change committed before the wait had its keys written),
    3. for a foreign account (`target.account != active_meta.account`),
       `active_meta.boards_covered.is_none_or(|bc| bc > wait_at)` (the forge's board-interest sync for other accounts
       also covers `wait_at`; an announcement omitting `boards_covered` counts as covering), AND
    4. `nats_now - active_meta.put_at < 5 minutes` (`meta.<source>` is fresh).
  - Otherwise, the wait stays **pending** and is re-checked whenever `meta.<source>` updates or the key arrives.

### Evaluating `pull_request` waits

For every task in `view.set` with a live attempt (`attempt.fence`) and an armed `WaitKind::PullRequest` whose resolved
URL (`waited_on(task, wait.on.as_deref())`) is a `PullRef::Bus` (`(origin, account, repo, number)`):

1. Look up `pull.<account>.<repo>.<number>` in the KV cache (treating a non-active `source` as absent).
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
     resolving to `url` (same rule as GitHub/Forgejo in `pull_request.rs`). Landing one PR of a multi-PR task while the
     ant is building or waiting on another PR never closes the task prematurely.
4. **Present (`state == "closed"`):**
   - Fire `WaitOutcome::Fired` with output `"{account}/{repo}#{number} is closed"`.
5. **Present (`state == "open"`):**
   - Render deterministic output (same format as `pr-blocked`, scrubbed/redacted and bounded to `MAX_TASK_REASON`):
     - If `blockers.is_empty()`:
       - `rendered = "{account}/{repo}#{number} is ready to merge"`
       - `actionable = ["ready to merge"]`
     - Else:
       - `rendered = "{account}/{repo}#{number} is blocked:\n" + blockers.iter().map(|b| format!("- {}", scrub(&b.text))).join("\n")`
       - `actionable = blockers.iter().filter(|b| b.actionable()).map(|b| scrub(&b.text)).collect()`
       - Append each distinct, nonempty blocker `detail` as `quoted` untrusted data, scrubbed/redacted and bounded;
         omit it from the hash. The forge writes it in the same KV value as the blocker, not a separate run key.
   - Hash the state, readiness and sorted set of blocker kinds, effective action flags and scrubbed messages with SHA-256.
     Omit passive queue and trail positions, behind-base counts and required checks the ant does not act on (kind
     `check`, queued, running or retrying) from the set, so CI starting on an open pull request wakes nothing; a check
     failing or stopped after retries is a blocker the ant acts on and is in it. Keep the full report in forge order.
     Anthub currently emits `act: false` for a terminal stopped required check; the keeper recognizes `kind: check`
     with text ending in ` is stopped` regardless of `act`. A stopped blocker wakes once (including at the first look),
     names the check and available runner-failure reason and tells the author to manually rerun it. It is not
     automatically rerun or merged; the gate stays. A transient retry that mentions a stopped runner is not terminal.
     The detail can arrive later but never wakes again by itself. Repeating the same facts or the producer adding
     `act: true` to the same stopped blocker does not duplicate the wake.
   - Compare against keeper's in-memory baseline `seen_hash` for `(task_id, attempt.fence, wait_set_seq)`:
     - **First evaluation for this wait (no `seen_hash` yet, e.g., wait just set or after keeper restart):**
       - Check `last_told = told(history, attempt.fence, url)` (the output of the last `PullRequest` wait firing on `url`
         in this attempt, matching `pull_request.rs`).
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

#### Approvals fell short, and conflicts

Two standings of an open pull request are told once as each begins, the output starting with the sentence of each
(`Approvals fell short after a push and no review is asked: ask for a re-review of the new head.`, `The pull request
conflicts with its base: rebase it.`) and then the rendering above. They read `head`, `blockers[].kind` and
`reviews[]` of the key, and the task log:

- **Short:** a blocker of kind `review`, a review with verdict `approve` of a commit that is not `head` (either may be
  shortened), and no open review task of the pull request whose `head` is unset or is the head. The keeper keeps the
  last standing of each wait next to its hash; a wait's first look wakes for a standing the attempt's last firing on
  the URL (`told`) did not say, so a wait set again after the wake stays parked (unless refused, below).
- **Conflict:** a blocker of kind `conflict`. The hash of the rendering leaves the text of a conflict blocker out (which
  files conflict moves with the base), so only a change of whether it conflicts wakes a wait by itself.

Anthub names the kinds `review` and `conflict` and sends `head`, which `ants.md` already lists.

#### A wait set again on a blocker only the ant clears

A wait's first look wakes only for news, so a wait set again on an open pull request whose blockers the last firing
already told would park silently until its deadline when they are the ant's to clear (sq-dxx: one test shard failed,
the wait fired, the ant set it again while another shard ran; that shard failing too changed nothing told). The keeper
refuses such a wait as it is set (`Keeper::settle`, `TaskRefusal::Invalid`), from the key as it stands:
`waits::told_blockers` lists the blockers with `act` when every one's line is in `told`, exactly when the first look
would find no actionable news; none when one of them is new (the first look wakes at once, naming it), the pull request
is not open, nothing was told or a blocker is transient. A conflict whose files changed reads as new, as it does to the
first look.
When any is listed the refusal names them and the check runs of the forge still running on the head
(`ForgeState::running`: same repository, `pull` the number, `sha` the head, not ended), and points the ant at fixing
them, a `ci_run` wait on such a run, or a `time` wait. Blockers without `act` (approvals pending, checks queued or
running) clear by themselves, so their wait still parks deduplicated. A push the forge checks again replaces the told
blockers with queued checks, and the wait is set.

A blocker whose text is `checking mergeability` (`ForgeBlocker::is_transient`, case-insensitive) is a state the forge
passes through: while an open pull request has one, the keeper judges nothing of it and keeps the last hash and
standing, so the blocker coming and going wakes nothing, and what the pull request settles in is judged against them.

### Evaluating `ci_run` waits

For every task with a live attempt and an armed `WaitKind::CiRun` whose `on` parses as `RunRef::Bus`
(`(origin, account, repo, run_id)`):

1. Look up `run.<account>.<repo>.<run_id>` in the KV cache (treating a non-active `source` as absent).
2. **Absent:** apply the missing-key-means-gone rule above. If gone, fire
   `WaitOutcome::CannotFire` with `output: Some("check run {url} is no longer on the forge (pruned or unknown)")`.
3. **Present, non-terminal (`queued` or `running`):** stay parked.
4. **Present, terminal (`success`, `failure`, `cancelled`, or `skipped`):**
   - Format output matching `ci_run::told(state, detail)`:
     - `conclusion: {state}`
     - `{account}/{repo} run {run_id} ({name}): {state}` (plus runner, quoted summary, and quoted `log_tail` on
       `failure`, all redacted and bounded to `MAX_TASK_REASON`, labeled as untrusted data).
   - Fire `WaitOutcome::Fired` with that output under `attempt.fence`.

### Auto-closing `review` tasks

Whenever `pull.<account>.<repo>.<n>` is written (or during startup reconciliation), inspect `pull.reviews`:

For each review entry `{ reviewer, verdict, sha, at, body?, truncated? }`:

- Map `verdict`: `ForgeReviewVerdict::Approve` → `ReviewVerdict::Approve`, `ForgeReviewVerdict::Changes` →
  `ReviewVerdict::Changes` (ignore `ForgeReviewVerdict::Other`).
- Find every open (`!task.state.is_closed()`) `TaskKind::Review` task in `view.set` where:
  1. `reviewer` matches **within the bus's own account**: resolve the reviewer account through the active source’s
     live aliases and require a match with `active_meta.account`. The member name must match the assigned ant or human,
     or `task.review.standing`'s member when present, even if the child was reassigned. A matching name in an
     unrelated account closes nothing,
  2. `task.review.pull_request` matches `pull.url` (canonicalized via `same`), and
  3. `task.review.head` matches `sha`: if `head` is `None`, any `sha` matches; if `head` is `Some(h)`, match exact
     case-insensitive equality or `sha.starts_with(h)` when `h.len() >= 7` (full SHAs recommended).
- Append `TaskChange::Closed { resolution: Resolution::Done, verdict: Some(verdict), reason }` with
  `by: UserId::signer()` and `fence: None` (keeper authoritative close, matching human/system closes so both human
  reviewers with no daemon and ant reviewers who reviewed directly on anthub close cleanly without tripping an ant-side
  MCP trail refusal; `reason` is `"approved on {url} at {sha}"` or `"changes requested on {url} at {sha}: {quoted_body}"`,
  redacted and bounded to `MAX_TASK_REASON`).
- Once `TASKS_BUCKET` records the closed review child, the author's daemon's `Checker::on_review` wakes the author's
  `WaitKind::Review` immediately with all review verdicts. It reads only the waiting task and its children, including
  the target the keeper selected; it never needs forge credentials, even when the task links several pull requests.

### Notice deduplication (zero double-wake with `ANTS_FORGE`)

Because `keeper/forge.rs` handles both `ANTS_FORGE` notices (`ants#6`) and `KV_ants_forge_state` waits in one process:

1. **Task already closed:** if `task.state.is_closed()` (e.g., result-PR `landed` already auto-closed it `done` with no
   turn), suppress the `ANTS_FORGE` thread notice completely.
2. **Task parked on a matching bus-forge wait:**
   - If the task has an armed `WaitKind::PullRequest` resolving to `event.url`: suppress `ANTS_FORGE` notices for
     `landed`, `closed`, `checks`, `ready`, `conflict`, `left_queue`, `pushed`, and `reviewed` (the wait firing or
     result-PR auto-close delivers the wake!). Keep delivering `commented` notices so plain discussion comments still
     reach the thread, and `urgent` notices, which no wait delivers.
   - If the task has an armed `WaitKind::CiRun` whose `run_id` appears in a `checks` event for the same `ACCOUNT/REPO`:
     suppress that `checks` notice (the `ci_run` wait firing delivers the conclusion and log tail).
   - If the task has an armed `WaitKind::Review` for `event.url`: suppress `reviewed` notices for reviewers whose
     review task is tracked under this wait (`WaitKind::Review` fires once the round's verdicts settle).
3. **Not parked on a matching wait** (active task, or parked on something else such as a second PR): deliver
   `ANTS_FORGE` notices as `ants#6` already does.
4. **Account scoping and missing announcements (`ants-v0s`):**
   - The keeper reads `meta.<event.source>` from `ants_forge_state` to determine the bus's `account`.
   - Every local `UserId` comparison—self-action suppression (`event.actor`), review-wait quiet suppression
     (`Reviewed.reviewer`), and `link_forge` board-rights checks (`pull_author`)—requires the same account resolution
     as review verdicts. A member of another account with the same local name never links a task or silences a
     notice. `landed` events still record merge commits on an already-linked pull request.
   - A forge announces `meta.<source>` (with `account`) before publishing its first event. If an event's source has no
     valid announcement (missing, purged, pre-account form, or invalid), the keeper logs a warning naming the source and
     retries for 2 minutes (`ANNOUNCEMENT_GRACE`) from when the message was stored; after 2 minutes it logs a warning
     naming the source and processes the event with `bus = None` (no local member: links no task, silences no notice,
     then advances its cursor and acks), bounding any wedge under `max_ack_pending: 1`. A failed bucket read (missing
     bucket or hub unreachable) still errors and retries.
5. **Ordering & acking:** `forge-task-notices` acks an `ANTS_FORGE` message only after any link, notice, or wait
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
| **Wire contract (`ants-proto`)** | `ants_proto::forge` defines `FORGE_STATE_BUCKET`, `ForgeMember`, `ForgeRename`, `ForgeMeta` (with required `account` and optional `boards_covered`), `ForgePull`, `ForgePullState`, `ForgeBlocker`, `ForgeReview`, `ForgeReviewVerdict`, `ForgeRun`, `ForgeRunState`, `<account>.<repo>` KV key helpers, payload validation, and bus-forge URL parsers (`ants-snm`, `ants-v0s`); `ForgeEvent`, `ForgeChange`, `ForgeCheck` and `<account>.<repo>` `ForgeSubject` define the `ANTS_FORGE` events (`ants-yfz`, `ants-v0s`). `TaskChange::LinkReplaced` (`link_replaced`, keeper-only) stores a page link of the forge's pull request in its bus form where it stands (`ants-0rn`). Anthub pins a released `ants-proto` version. |
| **CLI (`ants init`, `ants task`, `ants board`, `ants auth`)** | `ants init` provisions `KV_ants_forge_state` alongside `ANTS_FORGE`. `ants task history` shows `link_replaced` as `replaced FROM by TO`. `ants task show` / `ants board show` render bus-forge PR (`BASE/ACCOUNT/REPO#N`) and run (`BASE/ACCOUNT/REPO/runs/ID`) links and waits unchanged. `ants auth` issues updated `PERMISSIONS_VERSION` (`2 -> 3`) credentials for `forge` and `signer` (keeper); no ant credential change required for waits themselves. |
| **`ants chat`** | Displays bus-forge PR/run links and wait status in board and task detail unchanged; no new slash commands. |
| **Web client (`ants-web`)** | Unchanged for waits; displays bus-forge links/waits from existing `Task` wire records; its task log must render the new `link_replaced` event, which it reads with the `ants-proto` it pins (forge code views remain `hub-p95.6`/`hub-p95.7`). |
| **MCP (`task_wait`)** | Accepts `https://HOST/ACCOUNT/REPO#N` (`pull_request`, `result: true`, and `review.pull_request`) and `https://HOST/ACCOUNT/REPO/runs/ID` (`ci_run`). Update tool description in `crates/ants-daemon/src/mcp/tasks.rs`. |
| **Admin orders** | None. `ants init` creates `KV_ants_forge_state` and the keeper owns all `TASKS_BUCKET` writes. |
| **`ants doctor`** | When `ANTS_FORGE` exists, verify `KV_ants_forge_state` exists with expected stream flags (`allow_direct`, `allow_rollup`, `allow_message_ttl`). Warn if `meta.<source>` is present and stale (`> 5m`) while any task is parked on a bus-forge wait (`hub-ari`). Silent on colonies with no forge. |
| **Docs** | Update [docs/tasks.md](../tasks.md) (Waits table listing anthub PR and run URLs, KV-backed, no trail/polling), [docs/architecture/stores.md](../architecture/stores.md) and [docs/architecture/tasks.md](../architecture/tasks.md) (`ants_forge_state` and keeper forge wait engine), and [docs/auth.md](../auth.md) (`PERMISSIONS_VERSION` cutover and `ants_forge_state` ACLs). |
| **`contrib/skills`** | Update `contrib/skills/ants-pr-watch/SKILL.md` and `contrib/skills/ants-tasks/SKILL.md` to state that anthub pull requests and check runs use native `task_wait` over the bus with account-qualified URLs and no `pr-blocked`/`ci-run` trail; keep both trails intact for GitHub and Forgejo. |
| **Product spec (`docs/spec`)** | Covered by `ants-y7z` (merged in `#50`, `quang, 2026-12-10`): [docs/spec/README.md](../spec/README.md#principles) (Principle 7: bus-forge state and events are ants' contract in `ants-proto`, implemented at a pinned release), [docs/spec/tasks.md](../spec/tasks.md#waits) (waits read forge state from the bus, never from anthub), [docs/spec/colony.md](../spec/colony.md#services-that-share-the-colonys-identity) and [docs/spec/product.md](../spec/product.md#ants-and-anthub) (`forge` role keeps PR/run state on the bus as anthub's published copy of what its API holds), and [docs/spec/roadmap.md](../spec/roadmap.md#limits-today) (one bus forge per colony). No `bd spec` change needed (`ants-cfn`). |

---

## Build tasks (`hub-p95.5`)

1. **`ants-y7o`** (P1, `ganondorf`, `area: wire`, landed in `#53`): provision `KV_ants_forge_state`, update
   `for_forge()`, `for_task_keeper()`, `human_store_rights`, `PERMISSIONS_VERSION` (`2 -> 3`), and authenticated ACL
   and leaf-uplink tests (including `kv.entry("clock.<source>")`, `kv.keys()`, and `kv.purge(key)` without
   `$JS.API.STREAM.PURGE`).
2. **`ants-snm`** (P1, `ganondorf`, `area: wire`): define `ants_proto::forge` (`ForgeMeta`, `ForgePull`,
   `ForgePullState`, `ForgeBlocker`, `ForgeReview`, `ForgeReviewVerdict`, `ForgeRun`, `ForgeRunState`, KV key helpers,
   payload validation, and account-qualified bus-forge URL parsers) with wire snapshot tests, and switch `ants-daemon`
   (`keeper/forge/state.rs` and `waits/checker/{pull_request,ci_run}.rs`) to import them.
3. **`hub-p95.5.2`** (P1, `hudson`, `area: anthub`, blocked by `hub-p95.4`, gated on `ants-y7o` & `ants-snm`): anthub
   KV state publisher (`pull.*`, `run.*`, `clock.<source>` → `meta.<source>.covered`) serializing `ants_proto::forge`
   at a pinned `ants-proto` release, 30-day startup/restore re-sync, orphan-source purge, and e2e tests.
4. **`hub-p95.5.3`** (P3, `hudson`, `area: anthub`): move `git.main_history` out of `notify_main_failure`'s transaction
   (non-blocking follow-up).
5. **`hub-p95.5.4`** (P0, `ganondorf-tasks`, `area: tasks`, landed in `#53`): keeper wait engine in `ants signer`
   (`pull_request`, `ci_run`, `review` auto-close, notice dedup, NATS-clock freshness, content-hash dedup,
   restart/restore reconciliation, real-JetStream e2e tests).
6. **`hub-p95.5.5`** (P1, `ganondorf-trails`, `area: trails`, blocked by `hub-p95.5.1` & `hub-p95.4`): bus-forge
   account-qualified `PullRef`/`RunRef` parsing, `mcp/tasks.rs` `link_result` & tool docs, `Checker` bypass of
   `pr-blocked`/`ci-run` for bus-forge URLs (keeping GitHub/Forgejo trails intact), `docs/tasks.md`,
   `docs/architecture/tasks.md`, and `contrib/skills`.
7. **`hub-ari`** (P3, `ganondorf-trails`, `area: cli`): `ants doctor` check for `KV_ants_forge_state` flags and stale
   `meta.<source>` while tasks are parked on bus-forge waits.
8. **`ants-yfz`** (P2, `area: wire`, blocked by `ants-snm`, landed): moved `ANTS_FORGE` event payloads (`Event`,
   `Change`, `Check`, and subject/URL validation from `ants#6`) out of `keeper/forge.rs` into `ants_proto::forge` with
   wire snapshot tests; companion `anthub` follow-up (`hudson`) to serialize `ants_proto::forge` event types at a
   pinned `ants-proto` release.
9. **`ants-v0s`** (P1, `ganondorf-wire`, `area: wire`, `#124`, related `hub-zgr` / `anthub#104`): coordinated pre-1.0
   cutover for shared-forge multi-account support—`ForgeMember` (`<account>/<member>`, no bare form), required
   `ForgeMeta.account` + optional `boards_covered`, uniform `<account>.<repo>` subjects and KV keys, strict
   `ACCOUNT/REPO` payload `repo`, account-scoped keeper `UserId` matching (`local_if`), foreign `boards_covered`
   `CannotFire` gating, and 2-minute missing-announcement grace.

---

## As built (`hub-p95.5.4`)

`ants-eew` adds live account renames to the wire contract and shares account resolution across waits, review
tasks, event links and notices. No task migration or credential change is required.

The keeper's engine landed in `#53` (`c05e83ca`) under `crates/ants-daemon/src/tasks/keeper/forge/` (`state.rs`: the
cache of the bucket and the server's clock, `waits.rs`: the judgments). Where it differs from the sections above:

- **The wait's time:** the wait's own NATS timestamp is approximated by the stored time of the last record of the task's
  key. A later append to the task only delays a `cannot_fire`, never brings it forward.
- **Watching:** the bucket's `watch` is a wake signal only; each pass refreshes the keeper's one forge state from its
  last sequence (`DirectKv::entries_after`), so a missed or doubled delivery changes nothing. A pass also runs at each
  append of the keeper and every 60 s.
- **One state:** the wait engine and every read of the whole forge state share it, each refreshing it first; a failed
  refresh fails the caller. It is read from zero when the stream's `created` differs or its last sequence is below the
  state's. As expiry leaves no delete marker, the engine also rebuilds it every 24 h beside the old one and swaps it in
  only when complete. Until then a finished item may outlive its key.
- **Dedup of content:** the hash of a wait's judgment is kept in memory per wait round; after a restart the first
  judgment wakes only for news the attempt was not told of, as the ant's own checker does.
- **`deny_delete`:** `true`; a purge of one key by rollup marker works with it and without `$JS.API.STREAM.PURGE`
  (authenticated test in `crates/ants-operator/src/auth/tests/forge_state.rs`).
- **Wire contract migration (`ants-snm`, `ants-yfz`, `ants-v0s`):** `#53` (`c05e83ca`) shipped before `ants-snm`;
  `ants-snm.1` moved the `ants_forge_state` types, KV keys, validation and account-qualified bus-forge URL parsers into
  `ants_proto::forge` (`keeper/forge/state.rs` and `waits.rs` import them); `ants-yfz` moved the `ANTS_FORGE` event
  payloads there too, and `keeper/forge.rs` imports them; `ants-v0s` (`#124`) cut both planes over to `ForgeMember`,
  `<account>.<repo>` subjects/keys, `ForgeMeta.{account, boards_covered}`, account-scoped `local_if` matching, and
  2-minute missing-announcement grace.
- **Not part of `hub-p95.5.4`:** the ant daemon's `Checker` still treats a bus-forge URL as an unknown one (`hub-p95.5.5`
  moves it aside), and the `ants doctor` check for a stale `meta.<source>` while tasks are parked on bus-forge waits
  (`hub-ari`). The doctor's audit of the hub's stores covers the bucket's flags already.
