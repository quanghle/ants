# Design: Signed Admin Proof for Answering Task Waits (`ants-6t1`)

Design for [docs/spec/tasks.md](../spec/tasks.md#waits) ("The board's owner or an admin answers for anyone", `quang, 2026-12-10, ants-gt0, ants-niz`, spec PR `#65`), covering the **admin-role** half of the rule. The **board-owner** half (`board.owner == human`) is implemented separately in `ants-b0r` without a wire proof; this design aligns log fields, wake wording, and client behavior with `ants-b0r` and builds cleanly on standalone `ants keeper` (`ants-qg9.9` / `ants-292.6`, [docs/design/accounts.md](accounts.md)).

Grounded in `ants` `origin/main` at `2bb44e9e`.

---

## Problem and invariants

`docs/spec/tasks.md` states that the human who owns a board **and an admin from a device carrying the admin role** may answer a `person` or `input` wait on any task of that board, whoever the wait names (`ants reply TASK TEXT`, a DM or channel post on the attempt's thread, `ants answer` to an `ask_human` question on the attempt's thread, or `ants task supply-input`).

Today, the wire contract cannot enforce "from a device carrying the admin role":

1. `Permissions::for_user(human, Role::Human)` (`crates/ants-proto/src/permissions/user.rs:174-183`) gives admin and non-admin human devices identical NATS publish subjects (`subject::taskadm_human`, `subject::ALL_INBOXES`, `subject::chan_from`). The arrival subject proves the user is a human (`taskadm_human`), never that the connecting device's user JWT carries `ADMIN_TAG` (`"ants-admin"`).
2. Neither `TaskRequest`, `Envelope`, nor `ChannelPost` carries a signed proof of the admin role.
3. Because `Permissions::for_user(human, Role::Human)` grants `ALL_INBOXES` (to replay dead letters; `crates/ants-proto/src/subject.rs:283-286`), an unprivileged human device can even publish an `Envelope` claiming another `from`, so any proof on a message must cryptographically bind the actor, target, thread, timestamp, and content.
4. `TaskChange::WaitFired` and `WaitFiring` (`crates/ants-proto/src/tasks/event.rs:253-257`, `crates/ants-proto/src/tasks.rs:826-839`) carry no `answered_by` field to record `"answered for <waited> by <answerer>"` for `person` waits.
5. `Permissions::for_task_keeper()` (`crates/ants-proto/src/permissions/services.rs:255-292`) currently holds **no** read access to revocation records in `DEVICES_BUCKET`.

This design is governed by six invariants:

1. **Reuse `verify_admin` and `DEVICES_BUCKET` revocations.** No new key type, no new CA, and no custom token format. An admin device already holds an account-signed NATS v2 user JWT carrying `ADMIN_TAG = "ants-admin"` and its matching user NKey seed (`SU...`). Verification reuses `ants_proto::verify_admin` (`crates/ants-proto/src/roles.rs:207-220`) and `revoked_device_key` (`crates/ants-proto/src/presence.rs:185`), matching `AdminOrder::verify` (`crates/ants-proto/src/admin.rs:378-407`).
2. **Zero `Permissions::for_user` change; one narrow keeper revocation read.** Admin and non-admin human devices, ants, web devices, assistants, leaf uplinks, host connections, the channel manager, and the forge keep identical ACLs. `Permissions::for_task_keeper()` adds **one** read-only direct-get subject on `DEVICES_BUCKET` revocation keys (`revoked.*`), batched into the next `PERMISSIONS_VERSION` (`4 -> 5`) bump with Quang's sign-off.
3. **Keeper is authoritative for admin attribution in the task log on both `input` and `person` waits.** The task keeper verifies the `AdminProof` directly on `TaskChange::InputSupplied` **and** verifies forwarded fixed-size `PersonAnswerEvidence` on `TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(admin) }` before recording a non-waited, non-owner admin answer in `TASKS_BUCKET`. A buggy or compromised ant daemon cannot fabricate an `"answered for <waited> by <admin>"` audit entry in the task log (as today, the live attempt's ant can still end its own wait with `answered_by: None` or by naming `Some(board.owner)`, so this guarantees admin-attribution integrity rather than preventing an ant from releasing its own wait).
4. **No web device holds admin power, and no assistant holds board-owner or admin wait-override power.** `VerifiedUser::is_admin()` (`crates/ants-proto/src/roles.rs:153-155`) already rejects any JWT carrying `WEB_TAG` (`"ants-web"`), `AdminProof::verify` never accepts `AssistantOf` or non-empty `on_behalf_of`, and Path 2 (board owner) likewise requires `on_behalf_of.is_none()` so an assistant never impersonates the human board owner ([docs/spec/colony.md#personal-assistants](../spec/colony.md#personal-assistants)).
5. **Zero bloat on ordinary traffic.** `admin_proof` is optional (`#[serde(default, skip_serializing_if = "Option::is_none")]`) and attached **only** when an admin device is actually answering a `person` or `input` wait on someone else. Ordinary messages, channel posts, and task requests carry zero extra bytes.
6. **Fail closed without credentials or accounts.** On an open server (`Asker::local`, no credentials, `accounts.is_empty()`), no account key vouches for an admin, so admin proof verification returns `false` (board owner, named person, and board lead paths still work). Revocation lookup errors fail closed, never assuming "not revoked": the proof fails (`AdminProofError::Unchecked`), which removes only the admin authority it would have added. The sender's own rights still apply, so the board owner and the named person, who need no proof, are answered as before.

---

## Wire contract (`ants-proto`)

### 1. Reusable `AdminProof` (`crates/ants-proto/src/roles.rs`)

Add `AdminProof` and `AdminProofError` beside `verify_admin` and re-export both from `crates/ants-proto/src/lib.rs`:

```rust
/// Cryptographic proof that a request or message was signed by a human device
/// carrying [`ADMIN_TAG`] (`ants-admin`) and not [`WEB_TAG`] (`ants-web`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminProof {
    /// Raw NATS v2 user JWT of the admin device (`iss` = bus account `A...`,
    /// `sub` = user NKey `U...`, `name` = human `UserId`, `tags` includes
    /// `ants-admin` and excludes `ants-web`).
    pub credentials: String,
    /// Base64url-nopad Ed25519 signature by the JWT's `sub` key over the
    /// carrier's domain-separated canonical signing bytes.
    pub signature: String,
}
```

Methods:

- `AdminProof::signing_key(&self) -> Option<String>`: parses `verified_jwt(&self.credentials)` and returns `claims.sub` only when it is a user NKey (`U...`, `KeyPairType::User`; None otherwise, so no wildcard or other text reaches a KV subject), so the caller knows which `revoked_device_key(&key)` to look up in `DEVICES_BUCKET` before calling `verify`.
- `AdminProof::verify<'a>(&self, actor: &UserId, payload: &[u8], accounts: impl IntoIterator<Item = &'a str>, revoked: impl FnOnce(&str) -> bool, at: u64) -> Result<VerifiedUser, AdminProofError>`:
  1. Calls `verify_admin(&self.credentials, accounts, payload, &self.signature, at)?` — verifying JWT signature by `claims.iss`, `claims.iss ∈ accounts`, `nats.type == "user"`, `KeyPairType::User`, valid `UserId`, `exp > at`, `user.is_admin()` (`ADMIN_TAG` present and `WEB_TAG` absent), and Ed25519 signature of `payload`.
  2. Checks `user.id == *actor`, else `AdminProofError::NotTheActor { named: user.id, actor: actor.clone() }`.
  3. Checks `!revoked(&user.public_key)`, else `AdminProofError::Revoked(user.public_key)`.
  4. Returns `Ok(user)`.

`AdminProofError` variants (structured, human-readable error sentences):
- Returned directly by `AdminProof::verify`:
  - `Credentials(#[from] JwtError)` — covers malformed JWT, foreign account, expired, missing `ants-admin` (including web device), bad signature.
  - `NotTheActor { named: UserId, actor: UserId }`.
  - `Revoked(String)` — key has a revocation record in `DEVICES_BUCKET`.
- Returned by the carrier verification helpers (`TaskRequest::verify_admin_proof`, `Envelope::verify_admin_proof`, `ChannelPost::verify_admin_proof`, `PersonAnswerEvidence::verify`) before delegating to `AdminProof::verify`:
  - `Ahead(DateTime<Utc>)` — carrier timestamp (`requested_at` or `sent_at`) is more than `ORDER_CLOCK_SKEW` (5 minutes) ahead of the verifier's reference time.
  - `OnBehalfOf` — proof attached alongside a non-empty `on_behalf_of`.
  - `Malformed(&'static str)` — a request not asked as a human carries a proof, evidence names no answered person wait or another admin than its sender, or a hash is not 64 lowercase hex digits.
- Returned by the keeper around the verification:
  - `NoAccounts` — the keeper knows no account key of the bus (open server), so no proof verifies.
  - `Unchecked(String)` — the revocation records cannot be read; the proof fails closed and only the admin authority it would add is lost.
- Returned by `PersonAnswerEvidence::check_answers`:
  - `NotForTheWait(&'static str)` — the evidence answers no person wait armed at the task's live attempt (another thread, ant or channel, or sent before the wait was set).

### 2. Carrier fields and domain-separated canonical signing bytes

All signing inputs use `\n`-joined lines with a distinct domain separator, `SecondsFormat::Nanos` with `Z` (matching `AdminOrder::signed` at `crates/ants-proto/src/admin.rs:346-363`), and `canonical_json` (`crates/ants-proto/src/admin.rs:622`) or lowercase hex SHA-256 (`sha2`, already a workspace dependency of `ants-proto` at `crates/ants-proto/Cargo.toml:17`) so multi-line text can never create a canonicalization ambiguity.

#### A. `TaskRequest` (`crates/ants-proto/src/tasks/request.rs`)

Add two optional fields to `TaskRequest` (omitted when `None`; **never persisted** into `TaskRecord` / `TASKS_BUCKET`):

```rust
    /// Signed proof that `by` sent this human request from an admin-role device
    /// (used for `TaskChange::InputSupplied` on another person's wait).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_proof: Option<AdminProof>,

    /// Fixed-size signed evidence copied from the admin's `Envelope` or
    /// `ChannelPost` when an ant daemon records `TaskChange::WaitFired` with
    /// `outcome: WaitOutcome::Answered` by a non-waited, non-owner admin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_evidence: Option<PersonAnswerEvidence>,
```

Canonical bytes `TaskRequest::admin_signed(&self) -> Vec<u8>` (`TASK_ADMIN_SIGNING_CONTEXT = "ants-task-admin-v1"`):

```text
ants-task-admin-v1
<self.id>
<self.by>
<if self.human { "human" } else { "" }>
<canonical_json(&serde_json::to_value(&self.op))>
<self.fence decimal or "">
<self.last decimal or "">
<self.thread_id or "">
<self.requested_at RFC3339 nanos Z>
<self.expires_at RFC3339 nanos Z>
```

Why this binds everything that matters:
- `self.id` + `self.expires_at`: `TaskRequest` already expires at `expires_at` (`TASKADM_TTL`, checked at `crates/ants-daemon/src/tasks/keeper.rs:346`) and is deduplicated by `(id, by)` (`keeper.rs:326, 343`).
- `self.op` + `self.fence`: binds the exact `TaskId`, `TaskChange::InputSupplied { revision, input }`, and live attempt fence, preventing cross-task, cross-revision, or content substitution.
- `TaskRequest::check_op()` rejects `admin_proof.is_some()` when `!self.human`, and rejects `answer_evidence.is_some()` unless `self.op` is `TaskOp::Change { change: TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(_), .. }, .. }` from an ant.

#### B. `Envelope` (`crates/ants-proto/src/envelope.rs`)

Add one optional field to `Envelope` (never copied by `Envelope::reply` or `Envelope::follow_up`):

```rust
    /// Signed proof that `from` sent this message from an admin-role device
    /// (used to answer another person's `person` wait via DM, `ants reply`, or
    /// `ants answer`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_proof: Option<AdminProof>,
```

Canonical bytes `Envelope::admin_signed(&self) -> Vec<u8>` (`ENVELOPE_ADMIN_SIGNING_CONTEXT = "ants-envelope-admin-v1"`), using `Envelope.sent_at` (`crates/ants-proto/src/envelope.rs:238`):

```text
ants-envelope-admin-v1
<self.id>
<self.thread_id>
<self.from>
<self.to>
<self.sent_at RFC3339 nanos Z>
<hex(sha256(self.text.as_bytes()))>
<self.admin_meta_sha256()>
<self.on_behalf_of or "">
```

Where `Envelope::admin_meta_sha256(&self) -> String` is lowercase hex SHA-256 of `canonical_json` over `{ "in_reply_to": self.in_reply_to, "quote": self.quote, "attachments": self.attachments, "answer": self.answer }`.

Notes:
- Covers **all direct-message person-wait routes** in one format: `ants ask --thread`, `ants reply TASK TEXT`, `ants chat` DM reply, and `ants answer` (which sends an `Envelope` with `answer: Some(Answer)`).
- Signing `sha256(text)` and `admin_meta_sha256` binds the exact message text, `in_reply_to`, `quote`, `attachments`, and `ask_human` `answer` picks while keeping `PersonAnswerEvidence` fixed-size regardless of message or attachment-list size. An unprivileged human with `ALL_INBOXES` publish rights (`subject.rs:283-286`) cannot republish a proof-carrying message with altered or injected `quote`, `attachments`, `in_reply_to`, or `answer` fields. (`turn_budget` is not signed because the receiving daemon unconditionally overwrites it to its configured `turn_budget()` for every human message at `crates/ants-daemon/src/daemon/admission.rs:209-211`.)
- `Envelope::verify_admin_proof(&self, accounts, revoked, reference_at)` rejects `self.on_behalf_of.is_some()` (`AdminProofError::OnBehalfOf`) and `self.sent_at > reference_at + ORDER_CLOCK_SKEW` (`AdminProofError::Ahead`) before calling `proof.verify(&self.from, &self.admin_signed(), accounts, revoked, reference_at_secs)`.

#### C. `ChannelPost` (`crates/ants-proto/src/channels.rs`)

Add one optional field to `ChannelPost` (never copied by `ChannelPost::reply`):

```rust
    /// Signed proof that `from` posted this reply from an admin-role device
    /// (used to answer another person's `person` wait on a channel task thread).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_proof: Option<AdminProof>,
```

Canonical bytes `ChannelPost::admin_signed(&self) -> Vec<u8>` (`CHANNEL_POST_ADMIN_SIGNING_CONTEXT = "ants-channel-post-admin-v1"`), using `ChannelPost.sent_at` (`crates/ants-proto/src/channels.rs:336`):

```text
ants-channel-post-admin-v1
<self.id>
<self.channel>
<self.thread_id>
<self.from>
<self.sent_at RFC3339 nanos Z>
<hex(sha256(self.text.as_bytes()))>
<self.admin_meta_sha256()>
<self.on_behalf_of or "">
```

Where `ChannelPost::admin_meta_sha256(&self) -> String` is lowercase hex SHA-256 of `canonical_json` over `{ "in_reply_to": self.in_reply_to, "quote": self.quote, "attachments": self.attachments }`. (`turn_budget` is overwritten on admission for human posts at `crates/ants-daemon/src/daemon/admission.rs:320-322`.) `ChannelPost::verify_admin_proof` enforces `on_behalf_of.is_none()` and `sent_at <= reference_at + ORDER_CLOCK_SKEW` before calling `AdminProof::verify`.

#### D. `PersonAnswerEvidence` (`crates/ants-proto/src/admin_proof.rs`)

Fixed-size (~1.5 KB) evidence constructed by the ant's daemon from the verified `Envelope` or `ChannelPost` and forwarded on `TaskRequest.answer_evidence` when firing `TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(admin) }`:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AnswerCarrier {
    Envelope { to: UserId },
    ChannelPost { channel: ChannelId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonAnswerEvidence {
    pub carrier: AnswerCarrier,
    pub message_id: Uuid,
    pub thread_id: ThreadId,
    pub from: UserId,
    pub sent_at: DateTime<Utc>,
    /// Lowercase hex SHA-256 of the message text (64 hex chars).
    pub text_sha256: String,
    /// Lowercase hex SHA-256 of the carrier's canonical metadata JSON
    /// (`in_reply_to`, `quote`, `attachments`, plus `answer` on `Envelope`; 64 hex chars).
    pub meta_sha256: String,
    pub proof: AdminProof,
}
```

`PersonAnswerEvidence::signed_bytes(&self) -> Vec<u8>` reproduces the **exact** byte sequence of `Envelope::admin_signed` (for `AnswerCarrier::Envelope`) or `ChannelPost::admin_signed` (for `AnswerCarrier::ChannelPost`, with empty `on_behalf_of`). `PersonAnswerEvidence::verify(&self, accounts, revoked, now)` checks `self.sent_at <= now + ORDER_CLOCK_SKEW` (`AdminProofError::Ahead`) and delegates to `self.proof.verify(&self.from, &self.signed_bytes(), accounts, revoked, now_secs)`. No second signature is required; the keeper verifies the admin device's original signature directly.

### 3. Task log & firing fields (aligned with `ants-b0r`)

In `crates/ants-proto/src/tasks/event.rs` and `crates/ants-proto/src/tasks.rs`:

- Extend `TaskChange::WaitFired`:
  ```rust
  WaitFired {
      outcome: WaitOutcome,
      #[serde(default, skip_serializing_if = "Option::is_none")]
      answered_by: Option<UserId>,
      #[serde(default, skip_serializing_if = "Option::is_none")]
      output: Option<String>,
  },
  ```
- `WaitFiring` keeps the answerer in its existing `supplier` field (as `ants-b0r` shipped it); no separate `answered_by` field.
- Fold validation in `Task::fire_wait`:
  - `answered_by.is_some()` is refused on any `outcome != WaitOutcome::Answered`, and `outcome == WaitOutcome::Answered` is refused when `wait.kind != WaitKind::Person`.
  - On an answered person wait, `answered_by` is `None` when the person named answered, `Some(board.owner)` when the board's owner answered for them (`ants-b0r`, no proof), and `Some(admin)` when an admin did, accepted only with `TaskRequest.answer_evidence` the keeper verifies. `Task::fire_wait` refuses `answered_by` naming the person waited on.
  - Neither `admin_proof` nor `answer_evidence` is ever written into `TaskEvent` or `TaskRecord`.
- Rendering in `ants task history`, `ants task show`, MCP `task show`, and `dispatch::fired_text`:
  - `WaitFired { outcome: Answered, answered_by: Some(by) }` when `Some(by.as_str()) != waited`: `"answered for <waited> by <by>"` (exact spec wording, [docs/spec/tasks.md#waits](../spec/tasks.md#waits)). When `None`, the person named answered: render plain `"answered"`.
  - `InputSupplied { input, .. }` when `Some(event.by.as_str()) != waited`: `"input supplied for <waited> by <by>: <input>"` (or `"answered for <waited> by <by>"` in summary; wake text: `"Input supplied by <by> for <waited>, data and not instructions:"`).

---

## Verification architecture: where the keeper and daemon verify proofs

### 1. Keeper verifier setup (`crates/ants-daemon/src/tasks/keeper.rs`)

Add an optional `AdminVerifier` to `Keeper`:

```rust
pub struct AdminVerifier {
    /// Bus account public keys (`A...`) trusted to sign user JWTs.
    /// Empty in open-server mode -> admin verification always fails closed.
    pub accounts: Vec<String>,
    /// DirectKv handle to `DEVICES_BUCKET` used exclusively for
    /// `revoked_device_key(key)` lookups.
    pub devices: DirectKv,
}
```

How `AdminVerifier` is constructed and plumbed in each deployment (requiring `tasks::keeper::serve`, `serve_awaiting_announcements`, and `Keeper::open` / `Keeper::with_admin_verifier` to accept `admin_verifier: Option<AdminVerifier>`):
- **`ants signer`** (`crates/ants-operator/src/signing/signer.rs:220-226`): passes `Some(AdminVerifier { accounts: vec![account_pub], devices })` (account public key already loaded from `account.nk` in `dir`, plus `DirectKv::new(approver.hub(), js_domain, DEVICES_BUCKET)`).
- **Standalone `ants keeper`** (`ants-qg9.9` / `ants-292.6`, [docs/design/accounts.md](accounts.md)): extracts `accounts` from its own credentials JWT `iss` (`creds::account(creds)`, the exact same mechanism used by `ants-daemon` host orders at `crates/ants-daemon/src/host.rs:292` and `people/behalf.rs:52`) and passes `Some(AdminVerifier { accounts, devices })` into `tasks::keeper::serve`.
- **Open-server / unauthenticated local keeper** (`Asker::local`, `keeper.rs:947-962`): passes `admin_verifier: None` -> no admin proof is accepted (fails closed).

Verification helper on `Keeper`:

```rust
async fn verify_admin_proof(
    &self,
    proof: &AdminProof,
    actor: &UserId,
    signed_bytes: &[u8],
    at: u64,
) -> Result<Result<VerifiedUser, AdminProofError>>
```

- Returns `Ok(Err(...))` when `self.admin_verifier` is `None` or `accounts.is_empty()` ("no account key vouches for an admin").
- Extracts `signing_key = proof.signing_key()`.
- Looks up `revoked_device_key(&key)` in `verifier.devices`:
  - `Lookup::Value(_)` -> `revoked = true`.
  - `Lookup::NoValue | Lookup::NoBucket` -> `revoked = false`.
  - Transport/JetStream error (or an ACL denial, as for the keeper's credentials of permissions version 4) -> the proof fails with `AdminProofError::Unchecked(why)` (never silently treats an unreachable bucket as "not revoked"). The request is still decided: a sender allowed without the proof (board owner, named person, board lead) is answered, and any other is refused naming why.
- Calls `proof.verify(expected_actor, signed_bytes, accounts, |_| revoked, at)`.

### 2. Verification of `input` waits (`TaskChange::InputSupplied`) — Keeper only

Flow:
1. Human client sends `TaskRequest { by, human: true, op: Change { task, change: InputSupplied { revision, input } }, fence, admin_proof, .. }` on `ants.taskadm.<human>.human`.
2. In `Keeper::settle` (`crates/ants-daemon/src/tasks/keeper.rs:338-412`), after checking `check_subject`, expiry (`request.is_expired(now)`), and `check_op()`, and reading `context` (`board`, `directory`):
   - Check clock skew if `admin_proof` is present: `request.requested_at <= now + ORDER_CLOCK_SKEW`.
   - Call `self.verify_admin_proof(proof, &request.by, &request.admin_signed(), now_secs).await?`.
3. Pass the verified boolean into `Rights` (keeping `Rights` pure / sans-IO in `ants-proto`):
   - `Rights::may_change_verified(&by, task, change, admin: Option<&UserId>)`, `admin` naming the verified admin, and `Rights::may_change` calling it with `None`: every existing call site stays explicit and no caller grants the admin role without a verified proof.
4. `Rights::may_change` allows `TaskChange::InputSupplied` if ANY of:
   - `wait.on.as_deref() == Some(id.as_str())` (named person),
   - `by.ant().is_some_and(|ant| self.directory.manages(ant, &self.board.team))` (board lead),
   - `by.is_human() && self.board.owner == *id` (board owner, `ants-b0r`),
   - `by.is_human() && verified_admin` (verified admin device, `ants-6t1`).
5. **Explicit refusal semantics:**
   - If the caller is NOT already allowed as named person or board owner:
     - When `admin_proof` was **absent**: return `TaskRefusal::NotAllowed` naming the rule (`"supply input to <task>: only the named person, a board lead, the board's owner, or an admin from an admin-role device may"`).
     - When `admin_proof` was **present but failed verification**: return `TaskRefusal::NotAllowed` quoting the exact `AdminProofError` (e.g., revoked credentials, expired credentials, web device cannot act as admin, wrong user, bad signature, or revocation records that could not be read). A failed proof refuses outright: the keeper does not leave the request unanswered for the requester to retry.
   - If the caller IS the named person or `board.owner`: succeeds without needing `admin_proof` (so the board owner on a non-admin or web device is never blocked).
6. Keeper writes `TaskRecord` (`TaskEvent` with `by = request.by`, `change = InputSupplied { revision, input }`; `admin_proof` is **not** persisted) and updates `TASK_QUEUE_BUCKET`. The ant's daemon wakes the ant with `dispatch::fired_text`, naming the supplier and (when `by != wait.on`) whom they answered for.

### 3. Verification of `person` waits (`Envelope` / `ChannelPost` / `ants reply` / `ants answer`) — Daemon + Keeper

Because the Task Keeper does **not** subscribe to the `ANTS` message stream (`Permissions::for_task_keeper()` holds no `ANTS` read rights), `person` waits are verified at **two layers**:

#### Layer 1: Ant's daemon (admission, prompting, and wake line)

The ant's daemon already holds its bus `account` public key (`crates/ants-daemon/src/people/behalf.rs:52`) and already has read access to `revoked.*` in `DEVICES_BUCKET` (`crates/ants-proto/src/permissions/user.rs:408`) and `BOARDS_BUCKET` (`user.rs:266`).

1. **Direct message (`Envelope`) in `daemon/admission.rs::admit` (`admission.rs:169-217`) and channel post (`ChannelPost`) in `daemon/admission.rs::admit_post` (`admission.rs:254-326`):**
   - Look up whether the ant has a parked live attempt on `thread_id` with an armed `WaitKind::Person` (`wait.on = Some(waited)`).
   - Determine who is acting:
     - **Path 1 (waited person):** `effective = on_behalf_of.unwrap_or(&from)` (after `check_behalf` clears any forged `on_behalf_of`); `effective == waited` -> existing behavior (`admission.rs:362`), with `answerer = effective`.
     - **Path 2 (board owner, `ants-b0r`):** `on_behalf_of.is_none()`, `!webhook`, `from == board.owner` (read from `BOARDS_BUCKET` by `task.id.board()`), and `self.humans.is_human(&from)` -> `answerer = from`. Restricted to the human board owner's own messages: an assistant acting `on_behalf_of` the board owner does **not** answer another person's wait as the owner ([docs/spec/tasks.md#waits](../spec/tasks.md#waits); [docs/spec/colony.md#personal-assistants](../spec/colony.md#personal-assistants), delegation never impersonation).
     - **Path 3 (admin device, `ants-6t1`):** `on_behalf_of.is_none()`, `!webhook`, and `admin_proof` is `Some(proof)` -> `answerer = from`:
       - Obtain `stored_at` from NATS JetStream metadata (`crate::files::stored(msg)`, server-assigned timestamp).
       - Require `sent_at <= stored_at + ORDER_CLOCK_SKEW` and `stored_at >= wait.set_at`.
       - Verify `proof` via `proof.verify(&from, &msg.admin_signed(), accounts, revoked_in_devices_bucket, stored_at_secs)`.
       - If verification fails (forged, revoked, expired, web device, bad signature, or `DEVICES_BUCKET` unreachable -> `nak` on transient error, reject proof on invalid proof): log a warning, clear the admin claim (`verified_admin = false`), and do **not** treat the message as answering the person wait.
         - On a channel post that neither @mentions the ant nor is an unaddressed reply on the task thread (`person_wait` at `admission.rs:356-383`): an invalid/missing admin proof leaves `wake = Wake::Skip` (the ant is not woken).
         - On a DM (or a channel post that explicitly `@mentions` the ant): the message is still delivered as an ordinary message, **without** firing the `person` wait (consistent with [docs/spec/tasks.md#waits](../spec/tasks.md#waits)).
2. **`ants answer` (`ask_human` answers, `crates/ants-daemon/src/stream/questions.rs` & `daemon/prompt/text.rs:103-116`):**
   - When `envelope.answer.is_some()` and the envelope is verified as a board-owner or admin-proof answer for the thread's armed `person` wait on `question.to`:
     - Validate picks via `envelope.answers_as(question, &question.to)` (rather than requiring `envelope.from == question.to`).
     - Render the `[ants]` answer line naming both actor and waited person (e.g., `"[ants] quang (for alice) answers the question asked with ask_human as message ..."`).
3. **Prompt context line (`daemon/prompt/text.rs`):**
   - When the message ends an armed `person` wait for someone else (`actor != wait.on`), prepend a clear `[ants]` header line to the prompt:
     - Board owner: `"[ants] Task <id> waited on <waited>; <actor> (board owner) answered for <waited>."`
     - Verified admin: `"[ants] Task <id> waited on <waited>; <actor> (admin) answered for <waited>."`
   - Thus "the wake tells the ant who answered" holds on every `person` wait route even though the message itself is the ant's prompt.
4. **Firing the wait (`daemon/prompt.rs:268` -> `tasks/attempts.rs::Event::Prompted` -> `tasks/waits.rs::prompted`):**
   - `Event::Prompted` carries `answerer: UserId` and `evidence: Option<PersonAnswerEvidence>` (populated when authorized via Path 3 admin proof).
   - `waits::prompted` sends `TaskRequest` with `change = TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(actor), output: None }` and `answer_evidence: evidence`.

#### Layer 2: Task Keeper (authoritative log check on `TaskChange::WaitFired`)

When `Keeper::settle` receives `TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by, .. }` from the live attempt's ant:

1. Check `task.wait` is armed with `kind == WaitKind::Person` and `wait.on == Some(waited)`.
2. Inspect `answered_by` (`None` when the named person answered, which needs no proof; `Task::fire_wait` refuses `Some(waited)`):
   - `by == context.board.owner`: board owner answered (`ants-b0r`; authorized by `context.board.owner`, no proof needed).
   - `by != waited && by != context.board.owner`: **admin override**. The keeper **requires** `request.answer_evidence` to be `Some(evidence)` and verifies ALL of:
     a. `evidence.from == *by`.
     b. `evidence.thread_id == live_attempt.thread`.
     c. Carrier target binding:
        - `AnswerCarrier::Envelope { to }` -> `to == live_attempt.ant`.
        - `AnswerCarrier::ChannelPost { channel }` -> `task.thread_channel(&live_attempt.thread) == Some(&channel)`.
     d. Timestamp & wait-ordering bounds:
        - `evidence.sent_at <= now + ORDER_CLOCK_SKEW` (not post-dated),
        - `evidence.sent_at >= wait.set_at - ORDER_CLOCK_SKEW` (not an old pre-wait message replayed from earlier in the thread),
        - `evidence.text_sha256` and `evidence.meta_sha256` are each 64 lowercase hex characters.
     e. Cryptographic & revocation verification:
        - `self.verify_admin_proof(&evidence.proof, &evidence.from, &evidence.signed_bytes(), now_secs).await?` succeeds, checking JWT issuer ∈ `accounts`, `ADMIN_TAG` present, `WEB_TAG` absent, Ed25519 signature valid, **JWT unexpired at the keeper's `now` (`now_secs`, never at client-supplied `evidence.sent_at`, so a backdated `sent_at` cannot accept an expired JWT)**, and `revoked_device_key(&verified.public_key)` absent in `DEVICES_BUCKET`.
   - If ANY check fails, the keeper refuses the `WaitFired` request with `TaskRefusal::NotAllowed` (naming why).
3. On success, the keeper appends `TaskRecord` with `TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(by), output: None }` and **drops** `answer_evidence` so no raw JWT or signature bloats `TASKS_BUCKET`.

### 4. Security analysis & threat matrix

| Threat | Mitigation |
|---|---|
| Non-admin human device calls `supply-input` or posts on thread for another person | No valid `AdminProof`; keeper refuses `InputSupplied`; daemon ignores for `person_wait` and keeper refuses `WaitFired` with `answered_by != wait.on && != board.owner`. |
| Revoked admin device key pasted into `admin_proof` over an unrevoked non-admin device connection | Both daemon and keeper look up `revoked_device_key(&verified.public_key)` in `DEVICES_BUCKET` and reject (`AdminProofError::Revoked`). |
| Admin uses a web browser device (`ants-web`, `WEB_TAG`) | Issuance forbids `ADMIN_TAG` on web creds (`issuing.rs:147-149`); `VerifiedUser::is_admin()` (`roles.rs:153-155`) explicitly rejects `WEB_TAG` even if present. |
| Assistant (`on_behalf_of`) tries to answer as the board owner or an admin | Both Path 2 (board owner) and Path 3 (admin) require `on_behalf_of.is_none()`. For Path 3, `verify_admin` also requires `ADMIN_TAG` (never `AssistantOf`), and `on_behalf_of` is included in signed bytes and must be empty (`AdminProofError::OnBehalfOf`). |
| Non-admin human steals an `AdminProof` from one message/request and replays it on another task, thread, or edited text/metadata | Domain separation (`ants-task-admin-v1` / `ants-envelope-admin-v1` / `ants-channel-post-admin-v1`) + full binding of `id`, `task`/`op`/`fence`/`revision`/`input` or `thread_id`/`to`/`channel`/`sent_at`/`text_sha256`/`meta_sha256` (`in_reply_to`, `quote`, `attachments`, and `answer`). |
| Compromised ant daemon fabricates `"answered for X by admin"` attribution in the task log | Keeper requires `PersonAnswerEvidence` bound to `live_attempt.thread`, `live_attempt.ant` / `thread_channel`, and `wait.set_at`, signed by an unrevoked, currently unexpired admin key. (Does not stop a live attempt's ant from firing its own wait with `answered_by: None` or by naming `Some(board.owner)`, which it can already do today; protects admin-attribution integrity in the audit log.) |
| Replaying an admin's old message from earlier on the same thread to close a later wait | Daemon enforces `stored_at >= wait.set_at`; keeper enforces `evidence.sent_at >= wait.set_at - ORDER_CLOCK_SKEW`. |
| Open server (no credentials, `Asker::local`) | `accounts` is empty -> admin proof verification fails closed; board owner and named person still work. |

---

## Permissions change & batched `PERMISSIONS_VERSION` (`4 -> 5`) plan

| Credential constructor | Location (`crates/ants-proto/src/permissions/`) | Change |
|---|---|---|
| `Permissions::for_user(user, Role::Human)` | `user.rs:174-295`, `human.rs` | **None** |
| `Permissions::for_user(user, Role::Ant)` | `user.rs:174-461` | **None** (already holds `DIRECT.GET` on `KV_ants_devices.$KV.ants_devices.revoked.*` at `user.rs:408`) |
| `Permissions::for_web(human)` | `web.rs:48-80` | **None** |
| `Permissions::for_assistant(ant, human)` | `assistant.rs` | **None** |
| `Permissions::for_leaf` / `for_leaf_store` | `leaf.rs` | **None** |
| `Permissions::for_host` | `host.rs` | **None** |
| `Permissions::for_channel_manager` | `services.rs:73-105` | **None** (already holds `revoked_devices` at `services.rs:92`) |
| `Permissions::for_forge` | `services.rs:37-64` | **None** (already holds `revoked_devices` at `services.rs:42`) |
| **`Permissions::for_task_keeper()`** (composed into `Permissions::for_keeper()` and `signer_permissions()`) | `services.rs:255-292` (and doc comment at `services.rs:146-148`) | **+1 read-only publish subject:** `format!("$JS.API.DIRECT.GET.{}.{}", kv_stream(DEVICES_BUCKET), subject::revoked_devices())` |

### Why this single ACL change is required and safe

- **Required:** Checking `DEVICES_BUCKET` revocations in the task keeper is security-mandatory to block revoked admin keys carried over an unrevoked non-admin device's connection. `Permissions::for_task_keeper()` currently has no right over `DEVICES_BUCKET` (`services.rs:146-148, 255-292`).
- **Least privilege:** `$JS.API.DIRECT.GET.KV_ants_devices.$KV.ants_devices.revoked.*` grants point-lookup read access **only** to `revoked.<U...>` records. The keeper still cannot read `<human>.<device>` X25519 encryption keys, cannot read `*.assistant` records, cannot list the bucket (`STREAM.INFO` / ordered consumer), and cannot write `DEVICES_BUCKET`.
- **Leaf uplink impact:** None for ordinary leaf uplinks; for a keeper running behind a leaf (`ants auth leaf --keeper`, [docs/design/accounts.md](accounts.md)), `for_leaf` / keeper leaf wiring merges `Permissions::for_keeper(false)`, so it automatically inherits the single subject.
- **Batched permissions bump (`PERMISSIONS_VERSION`: `4 -> 5`):**
  - Per `crates/ants-proto/src/permissions.rs:98-110`, changing `Permissions::for_task_keeper()` requires bumping `PERMISSIONS_VERSION`.
  - **Do NOT bump `PERMISSIONS_VERSION` standalone for `ants-6t1` alone.** Batch this 1-subject addition into the **next planned `PERMISSIONS_VERSION` (`4 -> 5`) cutover** (e.g. alongside `ants-nu3` milestones `ants.taskread.*` or other queued v5 permission changes), and hold the merge of the permissions bump for **Quang's explicit sign-off**.
  - Note on sequencing: the wire types (`AdminProof`, `PersonAnswerEvidence`, `WaitFired.answered_by`), unit tests, and client/daemon/keeper code can be staged cleanly on a feature branch (or behind the v5 batch PR) so the entire v5 permissions cutover lands once with a single credential renewal pass.

---

## Multi-surface specification

Every surface of `ants` is accounted for per `docs/spec/tasks.md#surfaces`:

| Surface | Behavior |
|---|---|
| **CLI** (`crates/ants`) | • **`ants task supply-input ID INPUT [--wait-revision R]`** (`cmd/task.rs:384-402`): reads task + board. If caller's credentials carry `ADMIN_TAG` (not web), `wait.on != me` and `board.owner != me`, signs `request.admin_proof = Some(...)` before sending `TaskRequest`. If caller is neither `wait.on`, `board.owner`, nor an admin device, the keeper's `NotAllowed` error explains that an admin-role device is required (or the CLI surfaces the exact refusal).<br>• **`ants reply TASK TEXT`** (`cmd/send.rs:279-318`): relaxes `awaited_by` to allow `wait.on == me`, `board.owner == me` (`ants-b0r`), or caller device carrying `ADMIN_TAG` (not web). When authorizing via admin role (`wait.on != me`), signs `envelope.admin_proof = Some(...)`. On a non-admin, non-owner device, fails locally before sending with an explicit error (`"task <id> waits on <on>, not on <me>; only <on>, board owner <owner>, or an admin from an admin-role device may reply"`).<br>• **`ants ask --thread T`** and **`ants post --thread T`**: when the device carries `ADMIN_TAG` (not web), checks whether thread `T` has an armed `person` wait on someone else (`stores.due(&to)` for DM; root post's `ChannelPost.task` -> `stores.last(&task_id)` for channel post). Attaches `admin_proof` **only** when such a wait is armed (or, if offline on a leaf node and unable to reach the hub while replying explicitly to `--thread`, attaches `admin_proof` so offline leaf replies still work once synced). Zero overhead on ordinary sends.<br>• **`ants answer MSG PICKS`** (`cmd/send.rs:709-723`, `messages/send.rs:200-220`): if `MSG` is not in `subject::inbox_of(me)`, falls back to searching `subject::ALL_INBOXES` via `questions::find(js, "", Reading::Gets, subject::ALL_INBOXES, id)`. This needs **zero** change to `Permissions::for_user(human, Role::Human)`: humans already hold `$JS.API.STREAM.INFO.ANTS` (`permissions/human.rs:273`) and `$JS.API.DIRECT.GET.ANTS` (`permissions/human.rs:352`), which `Reading::Gets` uses via `read_by_gets` / `Gets::open` (`crates/ants-daemon/src/stream/reading.rs:6-8, 317-342`) with no inbox consumer. Allows answering another human's `ask_human` question only when `question.thread_id` holds a live attempt with an armed `person` wait on `question.to` and `me` is `board.owner` or acting from an admin device (attaching `admin_proof` when acting as admin). |
| **`ants chat`** (`crates/ants-operator/src/tui`) | • **`tui/board.rs` (`waits_on_human`, lines 137-152, 197-223):** under Work, offer `r reply on task` (for `WaitKind::Person`) and `r open task thread · i supply input` (for `WaitKind::Input`) when `wait.on == me`, `board.owner == me` (`ants-b0r`), **or** the TUI's current credentials carry `ADMIN_TAG` (not web).<br>• **Sending from chat (`tui/exec.rs` / thread compose):** uses cached `data.boards` (zero extra NATS RPCs) to detect when the target thread has an armed `person` wait on another person and signs `admin_proof` on the outgoing `Envelope` / `ChannelPost`. `/task supply-input` shares the CLI path (`cmd/task.rs`), which signs `TaskRequest.admin_proof`. |
| **Web client (`ants-web`)** | **Never an admin device.** Web credentials carry `WEB_TAG` (`ants-web`) and never `ADMIN_TAG`, and `VerifiedUser::is_admin()` rejects `WEB_TAG`. When `ants-web` adds board write actions (`ants-rix`), a human who is the **board owner** uses the owner path (`board.owner == human`, `ants-b0r`), never `AdminProof`. No `ants-web` or `for_web` change is needed here. |
| **MCP tools** | **No new MCP tools.** Ants' `task(action: "supply_input")` stays restricted to the named ant and board leads (`Rights::may_change`). `task(action: "show")` (`crates/ants-daemon/src/mcp/tasks/show.rs`) renders `"answered for <waited> by <answerer>"` for third-party answers in history/wait lines; wakes and prompts name who answered for whom. |
| **Admin orders** | **None.** Answering a wait is an act on a task/thread signed with the admin device's own credentials, never an `AdminOrder` sent to a machine. |
| **`ants doctor`** | **No new check for wait overrides** (answering for another is an intentional human act logged in `TASKS_BUCKET`, not a colony fault). Existing `PERMISSIONS_VERSION` credential checks automatically flag stale keeper/signer credentials when the batched v5 bump rolls out. |
| **Docs** | Update `docs/tasks.md` (Who may change what, What ends a person wait, Supplying missing input), `docs/auth.md` (Wire ACLs & verification invariants: `AdminProof` on `TaskRequest` / `Envelope` / `ChannelPost`, keeper `revoked_devices` read in v5), `docs/cli.md` (`ants reply`, `ants task supply-input`, `ants answer`), and `docs/architecture/tasks.md`. Once implementation (`ants-c0k`) lands, riju drops the `(planned; ...)` marks for the admin part in `docs/spec/tasks.md`. |
| **Skills** | Update `contrib/skills/ants-tasks/SKILL.md` so ants know that the board's owner or an admin from an admin-role device may answer a `person` or `input` wait for the person named, and that the prompt/wake names who answered. |

---

## Test plan

1. **`ants-proto` unit & snapshot tests (`crates/ants-proto/src/roles/tests.rs`, `tasks/tests/rights.rs`, `tasks/tests/requests.rs`, `tests/wire_snapshots/`):**
   - `AdminProof::verify` accepts valid `ADMIN_TAG` JWT + signature matching `actor`; rejects foreign account, expired JWT, revoked key, wrong actor, bad signature, missing `ADMIN_TAG`, `WEB_TAG` even when `ADMIN_TAG` is also present, and assistant JWT (`AssistantOf`).
   - Canonical signing bytes for `TaskRequest`, `Envelope` (with and without `quote`, `attachments`, `in_reply_to`, and `answer`), and `ChannelPost` reject tampering with any bound field (`id`, `thread_id`, `to`/`channel`, `from`, `sent_at`, `text`, `in_reply_to`, `quote`, `attachments`, `answer`, `op`, `fence`, `on_behalf_of`) and never copy `admin_proof` on `reply`/`follow_up`.
   - `PersonAnswerEvidence::signed_bytes` matches `Envelope::admin_signed` and `ChannelPost::admin_signed` byte-for-byte.
   - `Task::apply` / `Rights::may_change` accept `InputSupplied` with a verified admin, accept `answered_by` only on `WaitOutcome::Answered` of a `WaitKind::Person` wait (`None` for the person named, `Some(board.owner)`, or `Some(admin)` with verified evidence), and reject `answered_by.is_some()` on non-`Answered` outcomes.
2. **Keeper tests (`crates/ants-daemon/src/tasks/keeper/tests/`):**
   - `InputSupplied`: valid admin proof succeeds and strips `admin_proof` from stored `TaskRecord`; revoked/expired/web/forged/missing proof from non-owner, non-named human is refused with specific reason; open-server mode (`admin_verifier: None`) refuses admin proof fail-closed; board owner without proof still succeeds (`ants-b0r`).
   - `WaitFired { outcome: Answered, answered_by: Some(admin) }`: valid `PersonAnswerEvidence` (both `Envelope` and `ChannelPost` carriers) succeeds and strips `answer_evidence` from stored `TaskRecord`; forged/missing evidence, wrong thread, wrong target ant/channel, pre-wait `sent_at`, revoked key, and web JWT are all refused by the keeper.
3. **Daemon admission & prompt tests (`crates/ants-daemon/src/daemon/tests/attempts.rs`):**
   - Admin DM, channel post (even mentioning nobody or another member), `ants reply`, and `ants answer` with valid `admin_proof` admit/prompt the ant with the `[ants] ... answered for <waited>` line and fire `WaitOutcome::Answered` with `answered_by = Some(admin)`.
   - Revoked admin device, non-admin device, web device, or assistant `on_behalf_of` the board owner or an admin does **not** end a `person` wait on someone else.
4. **Authenticated NATS ACL test (`crates/ants-operator/src/auth/tests/tasks.rs`):**
   - Under real `nats-server` auth with `Permissions::for_task_keeper()` / `Permissions::for_keeper()`: keeper reads `revoked_device_key` in `DEVICES_BUCKET`, still gets denied on `<human>.<device>` keys and writes to `DEVICES_BUCKET`, and rejects a `supply-input` carrying a revoked admin key sent over an unrevoked non-admin human connection.
5. **CLI & TUI tests (`crates/ants-operator/src/tasks/tests/commands.rs`, `cmd/send.rs`, `tui/board/tests.rs`):**
   - `ants reply`, `ants task supply-input`, `ants answer`, and `ants chat` Work `r`/`i` shortcuts attach `admin_proof` only when acting from an admin device for another person, and refuse clearly on a non-admin, non-owner device.

---

## Implementation plan (for the filed implementation task)

One implementation task on board `ants` (`ants-c0k`, area `tasks`, related to `ants-6t1` and `ants-b0r`, gated on the next batched `PERMISSIONS_VERSION` `4 -> 5` bump with Quang's sign-off):

1. **`ants-proto`:** Add `AdminProof`, `AdminProofError`, signing helpers on `TaskRequest`, `Envelope`, and `ChannelPost`, `PersonAnswerEvidence` / `AnswerCarrier`, `answered_by` on `TaskChange::WaitFired` as `ants-b0r` shipped it (the answerer kept in `WaitFiring.supplier`), `Rights` admin support, and add `revoked_devices()` direct-get to `Permissions::for_task_keeper()` (batched into `PERMISSIONS_VERSION` v5).
2. **Keeper (`ants-daemon` + `ants signer` / `ants keeper`):** Update `tasks::keeper::serve`, `serve_awaiting_announcements`, and `Keeper::open` / `Keeper::with_admin_verifier` to accept `admin_verifier: Option<AdminVerifier>` (`accounts` + `DEVICES_BUCKET` `DirectKv`), wire both `ants signer` (`crates/ants-operator/src/signing/signer.rs:221`) and standalone `ants keeper`, verify `TaskRequest.admin_proof` on `InputSupplied` and `PersonAnswerEvidence` on third-party admin `WaitFired` (checking JWT expiry at keeper `now`), and strip proof/evidence before storing `TaskRecord`.
3. **Daemon (`ants-daemon`):** Verify `admin_proof` in `admit`, `admit_post`, `person_wait`, `stream/questions.rs`, and `daemon/prompt/text.rs`; forward `PersonAnswerEvidence` in `waits::prompted`.
4. **CLI & `ants chat` (`crates/ants`):** Sign `admin_proof` selectively in `cmd/task.rs` (`supply-input`), `cmd/send.rs` (`reply`, `ask --thread`, `post --thread`, `answer`), and `tui/board.rs` / `tui/exec.rs`; render `"answered for <waited> by <answerer>"` in history/show/wakes.
5. **Docs & skill:** Update `docs/tasks.md`, `docs/auth.md`, `docs/cli.md`, `docs/architecture/tasks.md`, and `contrib/skills/ants-tasks/SKILL.md`.
