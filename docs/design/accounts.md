# Design: Sign-up on the host, accounts service, hosted colony signer, and terminal pairing

Design for `docs/spec/accounts.md`, with
[docs/spec/colony.md](../spec/colony.md#a-colony-on-a-hub),
[docs/spec/colony.md](../spec/colony.md#humans-joining-and-leaving),
[docs/spec/clients.md](../spec/clients.md#the-web-client),
[docs/spec/operations.md](../spec/operations.md#setting-up), and
[docs/spec/roadmap.md](../spec/roadmap.md) (`ants-7yv`, anthub PR #111 `1181e639`; build epic `ants-292`, step 1
`ants-292.1`; un-deferring `ants-qg9.9`), aligned with anthub's multi-colony sharing spec (`hub-k53`, anthub PR #96
`a9a883b0`; anthub design PR #104 `docs/design/sharing.md`) and ants-web's host page epic (`web-idv`, cross-team tasks
`ants-k4m`, `ants-404`, `ants-9lt`). Passkeys follow quang's 2026-12-16 identity decision (`ants-f5w`, spec PR #427;
`ants-292.16`). Builds on [docs/design/multi-colony.md](multi-colony.md).

---

## Problem and invariants

Today `ants` requires an operator to provision every colony by hand (`ants auth init` / `ants auth init --shared`),
run a single-colony `ants signer` that also embeds all four colony keepers (tasks, teams, trails, reactions) beside
`account.nk`, and register humans exclusively through GitHub's device flow over public NATS bootstrap credentials
(`crates/ants-operator/src/signing/registrar.rs`, `crates/ants-operator/src/cmd/login.rs`). A person with no colony cannot sign up on a
shared host, Google and Apple sign-in do not exist, and a shared forge such as anthub cannot discover new colonies,
verify cross-colony person identity, or receive rotated forge credentials without operator intervention.

This design adds self-service sign-up on a shared host, splits the keyless colony keepers off `ants signer`
(`ants-qg9.9`), defines the published directory and lifecycle contract in `ants-proto`, adds HTTPS terminal pairing
(`ants login`) and two-phase key export (`ants colony export`), and generalizes self-hosted `ants signer` to Google,
Apple, and GitHub — governed by nine invariants:

1. **Zero new binary crates; single `ants` binary with opt-in `host` feature.** The standalone keyless keeper
   (`ants keeper`) is compiled into the default `ants` binary for every colony. All four multi-tenant host services
   (`ants host operator`, `ants host signer`, `ants host keeper`, `ants host accounts`) and `crates/ants`'s direct
   `rusqlite` dependency sit behind a Cargo feature **`host`** (default off in user release archives, enabled via
   `--features host` for host builds), keeping the user binary lean while staying one `ants` binary (Principle 6;
   `scripts/check.sh --footprint` must stay `< 10 MB` idle RSS for `ants daemon` under both feature sets). Everything
   reuses crates already in `Cargo.lock` (`ring`, `nkeys`, `hyper`, `tokio-rustls`, `async-nats`, `scrypt`,
   `crypto_secretbox`, plus promoting bundled `rusqlite` from `ants-sense` and `zeroize` from `nkeys` to
   `[workspace.dependencies]`).
2. **Strict secret and process isolation.** Four host processes run under four distinct OS users with disjoint `0700`
   state directories and zero shared secret files:
   - The operator **root** key (`O…`) stays offline; only a delegated operator signing key lives in `ants host operator`
     on a private network unreachable from the internet.
   - Colonies' `(account.nk, store.nk)` keys live only in `ants host signer`, encrypted at rest, decrypted for one
     signing call into `Zeroizing` memory, and cryptographically bound to their colony public key so one colony's key
     can never sign for another.
   - Colony keepers (`ants keeper` / `ants host keeper`) hold **no** account key (`ants-qg9.9`).
   - OAuth/OIDC provider secrets and the accounts record-signing key live only in `ants host accounts`.
3. **Identity check only at boundaries; never on the runtime path.** Google, Apple, and GitHub are contacted only at
   sign-up, device pairing/sign-in, provider linking *(being added to `docs/spec/accounts.md` by `riju`)*, invitation
   acceptance, recovery, and fresh-check gates for privileged actions *(admin pairing is spec; fresh checks on key
   export, deletion, and unlinking are pending `quang`'s confirmation — see [Open questions](#open-questions-for-quang))*.
   Renewals and all colony runtime traffic never call any identity provider. An enterprise colony's periodic check is
   a separate loop that can only remove. Provider tokens are used once to read
   the link key `(issuer, subject)` and discarded immediately — never stored and never sent over NATS.
4. **Stateless accounts API; zero sessions or cookies.** Following `docs/spec/clients.md`, neither the CDN Worker nor
   the accounts service keeps bearer sessions or cookies. Authenticated API calls carry an unrevoked hosted-colony
   device JWT (or, for a person with zero active hosted colonies, a short-lived person-only `ants-accounts-only` JWT
   with zero NATS permissions) and a per-request Ed25519 signature with timestamp + nonce replay protection.
5. **No private key ever travels.** Devices generate their own Ed25519 NKeys (`U…`, non-exportable WebCrypto in the
   browser; local NKey + XKey in `ants login`). Registered services (anthub, hosted keeper) register their public `U…`
   keys and receive only signed user JWTs. When an owner takes a colony's keys out, seeds are end-to-end X25519-sealed
   to an ephemeral CLI key — never exposed to the browser or plaintext HTTP logs.
6. **One-way boundary with anthub and external services (Principle 7).** `ants` never calls anthub and never depends on
   it. `ants host accounts` publishes pinned-key-signed, zero-PII records on its own NATS bus account; readers (anthub,
   and `ants host signer` for renewal membership checks) read them via a read-only `directory-reader` NATS role and keep
   their last verified state across host outages.
7. **Person identity is vouched by the host, not self-asserted by a colony.** Hosted human user JWTs carry
   `ants-person:<person_id>`, but services like anthub honor that claim only when the host-signed `ColonyMembership`
   record for `jwt.iss` currently lists `(person_id, jwt.name)`.
8. **Shared-hub colony isolation preserved (`docs/design/multi-colony.md`).** Every hosted colony is an isolated
   `(bus, store)` NATS account pair with `token_req: true` private store exports, per-colony activation JWTs, and
   host-enforced JetStream/connection caps. Nothing in `ants` crosses colonies.
9. **Self-hosted colonies stay first-class.** Every colony can still run on its own hub (`ants setup`, `ants auth`,
   `ants signer`, `ants keeper`) with zero host dependency, and any hosted colony owner can take its keys out and adopt
   them onto a self-hosted hub.

---

## Host topology, process isolation, and the operator's keys

### Single-binary process topology

All four host services are subcommands under `ants host` (compiled under Cargo feature `host`):

| Subcommand | Role | OS user | State dir (`0700`) | Exclusive secrets (`0400` / systemd `LoadCredential=`) | Network exposure |
| --- | --- | --- | --- | --- | --- |
| `ants host operator --config FILE` | Operator-key service (NATS account CRUD & revocations) | `ants-operator` | `/var/lib/ants-operator` | `operator-signing.nk` (`O…`), `$SYS` account signing/user creds, internal peer CA | Private only (Unix domain socket or loopback mTLS); never public |
| `ants host signer --config FILE` | Multi-tenant hosted colony signer | `ants-signer` | `/var/lib/ants-signer` | `signer.kek` (32-byte KEK), encrypted `signer.db` (`account.nk`/`store.nk` per colony), `directory-reader` creds for `accounts-bus`, internal mTLS key | Private internal RPC from `ants-accounts` + outbound internal RPC to `ants-operator` + outbound NATS to shared hub |
| `ants host keeper --config FILE` | Multi-tenant keyless colony keeper pool (tasks, teams, trails, reactions, channels, in-memory buckets) | `ants-keeper` | `/var/lib/ants-keeper` | Keeper's own `U…` NKey seed(s) + colony-issued keeper/channel-manager JWTs (**no `A…`/`O…` keys**) | Private internal RPC from `ants-accounts` + outbound NATS to shared hub |
| `ants host accounts --config FILE` | Accounts service, identity check, lifecycle orchestrator, directory publisher | `ants-accounts` | `/var/lib/ants-accounts` | Google/GitHub OAuth secrets, Apple `.p8` key, accounts record-signing key (`U…`), `accounts-bus` account key + NATS creds, internal mTLS client key | Public HTTPS (behind TLS reverse proxy) + private internal RPC to operator/signer/keeper + outbound NATS to `accounts-bus` |

Internal RPC edges are strictly: `accounts -> operator`, `accounts -> signer`, `accounts -> keeper`, and
`signer -> operator` (no `signer -> accounts` RPC; `ants host signer` reads membership from `accounts-bus` as a
read-only `directory-reader`). Internal RPCs use HTTP/1.1 over Unix domain sockets (`/run/ants-<svc>/rpc.sock`, mode
`0660`, verified by peer credentials: `SO_PEERCRED` on Linux — the production host target — and
`getpeereid`/`LOCAL_PEERCRED` on macOS/BSD for local development and tests) when co-located, or loopback/private-VLAN
mTLS with distinct client certificates per caller when split across hosts. No ambient bearer token files are shared on
disk.

Because the hosted entry (`crates/ants-server/src/host/command.rs:26`) and legacy operator
(`crates/ants-operator/src/lib.rs:133`) use `#[tokio::main(flavor = "current_thread")]`, all SQLite transactions and
cryptographic operations (`ring` HKDF/AEAD/RSA/ECDSA, `scrypt`/`age` export) run inside `tokio::task::spawn_blocking`
(matching `ants-sense`) so NATS pings and HTTP keepalives are never starved.

Four hardened Linux systemd system units live under `contrib/systemd/host/` (`ants-operator.service`,
`ants-hosted-signer.service`, `ants-hosted-keeper.service`, `ants-accounts.service`) using `DynamicUser=no`, dedicated
system users, `StateDirectory=`, `RuntimeDirectory=`, `LoadCredential=`, `ProtectSystem=strict`, `NoNewPrivileges=true`,
and `PrivateTmp=true`.

### The operator's keys and `ants host operator`

Today `crates/ants-operator/src/auth.rs:406-433` signs account JWTs directly with `operator.nk` under `resolver: MEMORY`. On a
shared host, the operator root key never sits on an online machine (`docs/spec/accounts.md#the-host-and-its-parts`).
`ants` already requires `nats-server >= 2.15.3` (`crates/ants-daemon/src/bus/connect.rs:21-31`), which supports
`resolver: FULL`, `allow_delete: true`, `$JS.API.ACCOUNT.PURGE.<account>`, and multi-subject consumer `filter_subjects`
(added in NATS 2.10).

1. **Offline root initialization (`ants host operator init-offline --out DIR`):** Run on an air-gapped or operator
   workstation. Generates:
   - `operator-root.nk` (`O…`) — kept offline in cold storage.
   - `operator-signing.nk` (`O…`) — deployed online to `ants-operator` only.
   - `system.nk` (`A…`) — the hub's `$SYS` account key.
   - `operator.jwt` — signed once by `operator-root.nk` with:
     ```json
     {
       "system_account": "<SYS_A...>",
       "signing_keys": ["<ONLINE_OP_SIGNING_O...>"],
       "strict_signing_key_usage": true,
       "type": "operator",
       "version": 2
     }
     ```
     `strict_signing_key_usage: true` forces `nats-server` to require delegated signing keys for all account claims,
     preventing accidental online use of the root key.
   - `system.jwt` — signed by `operator-signing.nk`.
   - `hub-base.conf` — NATS hub configuration using `resolver: FULL` with `allow_delete: true` (required by
     `nats-server` for account deletion; off by default), `max_control_line: 65536`, `jetstream: enabled`,
     `feature_flags` (`js_ack_fc_v2`, `js_api_reply_v2`), `operator: <operator.jwt>`, `system_account: <SYS_A...>`, and
     exact `websocket { allowed_origins: ["https://<shared-origin>"] }`.
2. **Online signing key rotation:** Two-step offline procedure: (a) offline, re-sign `operator.jwt` adding the new
   `O_new` to `signing_keys` alongside `O_old` and restart `nats-server` (`nats-server` does not hot-reload `operator:`);
   (b) deploy `O_new` to `ants host operator` and run `ants host operator resign-all` to push every account JWT signed
   by `O_new`; (c) offline, remove `O_old` from `signing_keys` and restart `nats-server`.
3. **Full-resolver account CRUD (reusing `crates/ants-operator/src/credentials/push.rs:61-135`):**
   - **Create (`POST /internal/v1/accounts`):** Idempotent on `bus_pub`. Validates the `host_spec`
     (`crates/ants-operator/src/auth/spec.rs:70-89`: `token_req: true` store exports and `store.nk`-signed activation JWTs),
     applies `ColonyLimits`, signs `store` and `bus` account JWTs with `operator-signing.nk`
     (`iss = <online_op_signing_pub>`), persists the colony metadata in `operator.db` (SQLite WAL), and pushes
     **`store` before `bus`** via `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE` so the store exports exist before bus imports
     bind.
   - **Update / upgrade (`PUT /internal/v1/accounts/{bus_pub}`):** Applies new `ColonyLimits`, updated `host_spec`
     exports/imports, or revocations; pushes **`bus` before `store`** (`crates/ants-operator/src/auth.rs:176-179`) so existing
     connections never hit a window where `store` demands new activation tokens before `bus` holds them.
   - **Revocation push (`POST /internal/v1/accounts/{bus_pub}/revocations`):** Merges pruned revocations
     (`expires_at > now`), enforces the `<= 8,000` active keys / `<= 900 KiB` signed JWT ceiling
     (`docs/design/multi-colony.md#bounding-revocations-per-account`), re-signs the account JWT, and pushes via
     `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE` so `nats-server` disconnects revoked users immediately. Optionally also
     serves the colony-signed HTTPS revocation contract (`crates/ants-operator/src/credentials/host.rs`) for self-hosted
     colonies hosted on the same shared cluster (`ants-wju`).
   - **Delete (`DELETE /internal/v1/accounts/{bus_pub}`):** Idempotent — deleting an already-deleted or unknown
     `bus_pub` returns `200 OK` so crashed delete sagas can retry safely. Execution order:
     1. Push a wildcard revocation (`"*": now`) on both `bus` and `store` via `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE`,
        dropping every live client connection immediately.
     2. **Purge JetStream state before deleting the account claim:** send a request on the `$SYS` connection to
        **`$JS.API.ACCOUNT.PURGE.<store_A>`** and **await its reply** (acknowledgement returns only after JetStream
        purge effects are stored on the server).
     3. Sign a NATS v2 `generic` delete claim (`nats: { "type": "generic", "version": 2, "accounts": [bus_pub,
        store_pub] }`) with `operator-signing.nk` and publish it to `$SYS.REQ.CLAIMS.DELETE` (removing `bus` and
        `store` from the full resolver).
     - **Verification & fallback requirement (Task 5):** Task 5 MUST pin both `$JS.API.ACCOUNT.PURGE.<store_A>` and
       `$SYS.REQ.CLAIMS.DELETE` signed by a delegated operator signing key under `strict_signing_key_usage: true` in a
       real-`nats-server` (`>= 2.15.3`) integration test. If the bundled `nats-server` rejects a signing-key-signed
       `CLAIMS.DELETE` (requiring the offline root key), `ants host operator` instead follows step 2 by pushing
       `revoke "*"` with zeroed limits (`conn: 0, leaf: 0, mem_storage: 0, disk_storage: 0, streams: 0, consumer: 0`) via
       `CLAIMS.UPDATE` (making the purged accounts immediately dead and unusable) and records `(bus_pub, store_pub)` in
       a `pending_root_delete` table for periodic offline root-key `CLAIMS.DELETE` sweeps.
4. **Parameterized `ColonyLimits`:** Replaces the hardcoded `-1` values in `crates/ants-operator/src/auth.rs:447-454`. Configurable
   per tier (`personal`, `team`) in `operator.toml` and reloadable on `SIGHUP`:
   - **Store account:** `disk_storage`, `mem_storage`, `streams` (minimum 50 per `auth/spec.rs:87`), `consumer`,
     `max_bytes_required: false` (required by `docs/design/multi-colony.md:671-672`), `conn: 0` (or `leaf` limit if host
     permits leaf uplinks), `exports: -1`, `wildcards: true`.
   - **Bus account:** `conn`, `subs`, `payload: 1048576`, `data: -1`, `leaf: 0` (configurable if host permits leaf
     uplinks), `imports: -1`, `exports: 0`, `wildcards: true`, all JetStream fields `0`.

   Proposed operational defaults (host-configurable in `operator.toml`; not product-spec decisions):

   | Tier | `disk_storage` | `mem_storage` | `streams` | `consumer` | `conn` (bus) | `leaf` |
   | --- | --- | --- | --- | --- | --- | --- |
   | `personal` | 1 GiB | 64 MiB | 64 | 256 | 64 | 0 |
   | `team` | 10 GiB | 256 MiB | 128 | 1024 | 256 | 0 |

---

## Multi-tenant hosted colony signer (`ants host signer`)

### Envelope encryption at rest and per-call signing

`credentials/age.rs` (`scrypt WORK_FACTOR = 18`, ~256 MiB and hundreds of ms per decrypt) is designed for offline backup
files, not hot-path multi-tenant signing. `ants host signer` uses fast envelope AEAD built solely on workspace `ring`
and `zeroize`:

- **Master KEK (`signer.kek`):** 32-byte random key loaded at startup into `Zeroizing<[u8; 32]>` from a mode-`0400`
  credential file (via systemd `LoadCredential=`), tagged with `kek_id: u32`. A keyring file may hold previous KEKs
  (`kek_id -> [u8; 32]`) during online rotation (`ants host signer rotate-kek` re-wraps DEKs without decrypting any
  colony seed).
- **Per-colony envelope in `signer.db` (SQLite WAL, `synchronous = FULL`):**
  1. On colony creation, generate a random 32-byte per-colony DEK (`Zeroizing<[u8; 32]>`).
  2. Derive a wrapping key via `ring::hkdf::HKDF_SHA256(salt = wrap_salt_16B, ikm = KEK[kek_id], info =
     b"ants-hosted-signer-dek-v1\0" || colony_bus_pub)` and wrap the DEK with `ring::aead::CHACHA20_POLY1305` using
     random 12-byte nonce and `AAD = b"dek-v1\0" || kek_id_be4 || colony_bus_pub`.
  3. Encrypt `account.nk` and `store.nk` seeds individually under the colony DEK with random 12-byte nonces and
     `AAD = b"seed-v1\0" || colony_bus_pub || b"\0" || key_kind` (`"bus"` or `"store"`).
  - Binding `colony_bus_pub` and `key_kind` into both HKDF `info` and AEAD AAD makes cross-colony key substitution
    cryptographically impossible even under a storage bug or tampering (`docs/spec/accounts.md#the-host-and-its-parts`).
- **Per-call load and zeroize:** Every signing operation loads the row for `colony_bus_pub`, unwraps the DEK into
  `Zeroizing<[u8; 32]>`, decrypts only the needed seed into `Zeroizing<String>`, asserts
  `keypair.public_key() == colony_bus_pub` (or `store_pub`), executes the single Ed25519 sign call, and immediately
  drops the `KeyPair`, seed, and DEK before returning. Decrypted keys are **never** cached across requests.

### Storage schema (`signer.db`)

Replaces per-directory `issued.jsonl` and `revoked.json` for hosted colonies:

- `colonies(colony_id TEXT PRIMARY KEY, bus_pub TEXT UNIQUE NOT NULL, store_pub TEXT UNIQUE NOT NULL, kek_id INTEGER
  NOT NULL, wrap_salt BLOB NOT NULL, wrap_nonce BLOB NOT NULL, wrapped_dek BLOB NOT NULL, bus_nonce BLOB NOT NULL,
  enc_bus_seed BLOB NOT NULL, store_nonce BLOB NOT NULL, enc_store_seed BLOB NOT NULL, state TEXT NOT NULL,
  last_revocation_at INTEGER NOT NULL, created_at INTEGER NOT NULL)`
- `issued(colony_id TEXT NOT NULL, key TEXT NOT NULL, name TEXT NOT NULL, person_id TEXT, kind TEXT NOT NULL,
  device_id TEXT, label TEXT, xkey TEXT, admin INTEGER NOT NULL, web INTEGER NOT NULL, template TEXT, added_by TEXT,
  order_id TEXT, renewed_from TEXT, issued_at INTEGER NOT NULL, expires_at INTEGER, generation INTEGER,
  colony_only INTEGER NOT NULL, PRIMARY KEY (colony_id, key))` — `generation` is the person's membership generation,
  required on every human key.
- `member_fences(colony_id TEXT NOT NULL, person_id TEXT NOT NULL, through INTEGER NOT NULL,
  PRIMARY KEY (colony_id, person_id))` — only rises; no human key at or below it is issued or renewed
  ([The grant's generation and the fence](#the-grants-generation-and-the-fence)).
- `revoked(colony_id TEXT NOT NULL, key TEXT NOT NULL, revoked_at INTEGER NOT NULL, expires_at INTEGER,
  PRIMARY KEY (colony_id, key))` — automatically prunes rows where `expires_at <= now` before pushing to
  `ants host operator`.
- `directory_cache(bus_pub TEXT PRIMARY KEY, colony_state TEXT, state_seq INTEGER NOT NULL DEFAULT 0,
  members_json TEXT, members_seq INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL)` holds the verified
  snapshot from the signer's read-only directory connection. State and membership can arrive in either order.
  Each has its own sequence check. The signer can check renewals locally during an accounts outage.

### Responsibilities and runtime behavior

`ants host signer` holds **only** signing duties — no tasks, teams, trails, reactions, or channel-manager keepers:

1. **Internal RPCs (called by `ants host accounts`):**
   - `POST /internal/v1/colonies/{id}/create` (idempotent): generates `(account.nk, store.nk)`, stores encrypted
     envelope, builds `host_spec` (`auth/spec.rs`), returns `{ bus_pub, store_pub, host_spec }`.
   - `POST /internal/v1/colonies/{id}/bootstrap`: mints short-lived bootstrap creds, runs `ants_daemon::hub::init`
     (creating `ANTS` stream and all KV buckets), writes the creator's `HumanEntry` (`HUMANS_BUCKET`), and signs the
     initial user JWTs: owner browser device JWT (`WEB_TAG`, `ants-person:<person_id>`), keeper JWT (`for_keeper`),
     channel-manager JWT (`for_channel_manager`), and one `for_forge` JWT per host-registered service public key `U…`.
   - `POST /internal/v1/colonies/{id}/sign-human`: signs a human device JWT (`web` or `terminal`, optional `ADMIN_TAG`,
     optional `COLONY_ONLY_TAG`, always carrying `ants-person:<person_id>`, `DeviceId::tag`, and optional
     `DeviceKey::tag`) for the membership `generation` given, refused at or below the fence, records it in `issued`,
     and writes the device entry to `ants_devices` (for non-web devices with an `xkey`).
   - `POST /internal/v1/colonies/{id}/sign-service`: signs a `for_forge`, `for_keeper`, or `for_channel_manager` JWT for
     a caller-supplied public key `U…` with explicit TTL (default **30 days** for hosted `for_forge` and `for_keeper`
     JWTs). Used on colony creation, before expiry (at 15 days remaining), on `PERMISSIONS_VERSION` / role change, and
     when a registered service rotates its public key.
   - `POST /internal/v1/colonies/{id}/revoke`: revokes specific device keys or every key of a `(colony_id, person_id)`
     (used when removing a human from a team colony or revoking a single device). A person's revocation carries
     `through_generation`, raises the fence and takes the person's assistant there with it. It writes to `revoked`,
     records device revocations in `ants_devices` via short-lived `revoker_creds`, and calls `ants host operator` to
     push the updated bus account JWT immediately. Whole-person removal also revokes assistant keys issued for that
     person's colony names. Only after the operator acknowledges the push does it delete the person's entry, assistant
     grant, pre-allow rules and confirmations in `HUMANS_BUCKET` and retire each affected assistant's colony identity
     and shared settings ([Removal](#removal-one-path-for-every-cause)). A failed push deletes none of those records;
     a retry finishes them in order, including an identity delete that failed. A retried colony removal preserves a
     rejoined membership and its fresh assistant; a name with a live credential again keeps its identity, regardless
     of its new owner.
   - `POST /internal/v1/persons/{person_id}/revoke`: global deletion only. It takes a `request_id` (UUID) and
     tombstones the person plus every currently indexed key, including assistants, across the affected colonies in one
     signer transaction. It records device revocations and clears stale device entries alongside the operator push.
     For each colony it then takes the colony lock and rechecks the names and assistants before publishing, so a name
     reused while another colony was publishing or the lock was held keeps its new owner's records. Only after the
     operator acknowledges the push does it delete the affected human records and retire the assistant identities and
     shared settings. The same request id retries all effects and succeeds once the dependencies recover; a different
     id is refused. Propagation failure is `502 unavailable`, distinct from an invalid or conflicting request. New
     issuance and renewal for the tombstoned person fail, even when no colony still holds a key. Enterprise membership
     loss uses the colony route above, never this global route.
   - `POST /internal/v1/colonies/{id}/drain` / `export` / `delete`: freezes new signing (`state = 'draining'`), seals
     export bundle to an ephemeral X25519 recipient key (see [Taking the keys out](#taking-the-keys-out-ants-colony-export-and-self-hosted-adoption)), or wipes all
     rows for `colony_id`. Both `drain` and `delete` are **idempotent** (succeed on an already-drained or missing
     colony so delete sagas can retry safely after crashes).
2. **Per-colony NATS signing loop:** Because NATS binds each connection to one bus account, `ants host signer` connects
   per active hosted colony with short-lived `signer_creds` (`for_enroll_approver` + `for_account_holder` only — no
   registrar and no keepers!) using **jittered exponential backoff per colony** so a shared-hub restart never triggers a
   synchronized reconnect storm. It serves:
   - Manager ant requests & retirements (`ALL_ANT_REQUESTS`), reading templates from the colony's settings or refusing
     to human approval as today.
   - Admin-order enrollments (`ALL_ENROLL_REQUESTS`, `ordered::Ordered`). An admin order alone cannot grant admin.
     The signer requires the explicit grant and fresh authentication below even from an admin terminal.
   - **Credential renewals (`ALL_RENEW_REQUESTS`)** use local standing in every colony (ants-292.18).
     As in self-hosted `signing/registrar/renewal.rs`, hosted renewals never contact a provider or call
     `ants host accounts` synchronously.
     For a human device renewal, the signer verifies:
     (a) the current JWT is validly signed by this colony's `bus_pub`, unexpired, and unrevoked in `signer.db`; and
     (b) its `directory_cache` (maintained from `accounts-bus` via its own read-only `directory-reader` credentials with
     pinned key verification and monotonic `seq` checking) shows `colony_state == Active` and `(person_id, jwt.name)` is
     still listed in `ColonyMembership`.
     If `ants host accounts` is temporarily unreachable, renewals continue smoothly against the last verified
     `directory_cache` snapshot (matching Invariant 6), while any revocation already recorded in `signer.db` still stops
     renewals immediately. It re-signs with the same `ants-person:<person_id>`, `ADMIN_TAG`, and `WEB_TAG` flags (plus a
     rotated `U_next` key and `xkey`) for the standard TTL (30d terminal / 7d web).
   - **Scaling & sharding budget (measured in Task 6):** Target capacity is **up to 2,000 active colonies per signer
     shard** on the `current_thread` runtime (`RLIMIT_NOFILE >= 16384`), with per-colony RSS and SQLite
     `spawn_blocking` latency **measured by a benchmark/load test at `N = 200` colonies** in Task 6 (extrapolated to set
     the real shard ceiling before production). Above the measured ceiling, `ants host signer` shards horizontally by
     consistent hash of `bus_pub` (each shard owns a disjoint subset of `signer.db` and receives routed calls from
     `ants host accounts`).

---

## Splitting the colony keepers off `ants signer` (`ants-qg9.9`)

`ants-qg9.9` (currently deferred on board `ants`) is a prerequisite for hosted colonies and immediately improves
self-hosted security by removing all non-signing workloads from the process holding `account.nk`.

### Exact split of `signing/signer.rs`

Audit of `signer::serve` (`crates/ants-operator/src/signing/signer.rs:169-263`):

| Component | Current location | Needs `account.nk`? | Target |
| --- | --- | --- | --- |
| Manager ant requests & retirements (`ALL_ANT_REQUESTS`) | `signing/signer.rs:193, 234-237, 256` | Yes | **Stays in `ants signer`** |
| Human registrations & OAuth (`ALL_LOGIN_REQUESTS`, `Registrar`) | `signing/signer.rs:194, 238-241, 251-255` | Yes | **Stays in `ants signer`** (self-hosted) |
| Credential renewals (`ALL_RENEW_REQUESTS`) | `signing/signer.rs:195, 242-246` | Yes | **Stays in `ants signer`** |
| Admin-order enrollments (`ALL_ENROLL_REQUESTS`, `ordered::Ordered`) | `signing/signer.rs:196, 247-250` | Yes | **Stays in `ants signer`** |
| `record_holder` (`MACHINES_BUCKET` / `ACCOUNT_HOLDER_KEY`) | `signing/signer.rs:192, 289-314` | Names key holder | **Stays in `ants signer`** |
| **Tasks keeper** (`tasks::keeper::serve`, `ants_task_queue`, 60 s `REPAIR`, `forge::serve` notices & `ants_forge_state` waits) | `signing/signer.rs:220-226`, `ants-daemon/src/tasks/keeper.rs:608-661` | No | **Moves to `ants keeper`** |
| **Teams keeper** (`teams::keeper::serve`) | `signing/signer.rs:214-219`, `ants-daemon/src/teams/keeper.rs:113-125` | No | **Moves to `ants keeper`** |
| **Trails keeper** (`trail::keeper::serve`) | `signing/signer.rs:208-213`, `ants-daemon/src/trail/keeper.rs:138-147` | No | **Moves to `ants keeper`** |
| **Reactions responder** (`records::reactions::serve(..., ListsAndChanges)`) | `signing/signer.rs:197-207`, `ants-daemon/src/records/reactions.rs:357-377` | No | **Moves to `ants keeper`** |
| **Reply-feedback Prometheus metrics** (`--metrics ADDR`, `feedback::Feedback`) | `cmd/signer.rs:31-33`, `signing/signer/feedback.rs:17-89` | No | **Moves to `ants keeper`** |
| **In-memory bucket keeper** (`keep_in_memory` for `COLONY_BUCKET`, `PRESENCE_BUCKET`) | `signing/signer.rs:227, 319-328`, `permissions/services.rs:343-350` | No | **Moves to `ants keeper`** (hub-only; omitted on leaf uplinks) |

**Cleanups required by the split:**

1. **`leave_team` on ant retirement** (`signing/signer.rs:556, 766-774`, `signing/signer/ordered.rs:326`) currently
   writes `TEAMS_BUCKET` over the signer's main connection only because `signer_creds` merges `for_team_keeper()`. After
   the split, `leave_team` connects with short-lived `auth::team_keeper_creds` (already used by `ants auth revoke` at
   `crates/ants-operator/src/teams.rs:112`, narrowed to `DIRECT.GET.KV_ants_teams` + `$KV.ants_teams.directory`).
2. **Rename `ReactionsResponder::Signer` -> `ReactionsResponder::Keeper`** (`crates/ants-proto/src/reactions.rs:162`,
   `crates/ants-daemon/src/records/reactions.rs:350`; pre-1.0, no backward compat).
3. **`UserId::keeper()` migration:** Add reserved `UserId::keeper()` (`"keeper"`) to `UserId::is_reserved()`
   (`crates/ants-proto/src/ids.rs:124-139`). `UserId::signer()` stays reserved for self-hosted registrar approval
   requests (`signing/registrar/login.rs:285`). Migrate task-keeper events and forge wake notices from `UserId::signer()`
   to `UserId::keeper()` in `tasks/keeper.rs:140, 190`, `tasks/keeper/forge.rs:241`, `daemon/incoming.rs:56`,
   `delivery/unserved.rs:399`, `mcp/messages.rs:153`, and `mcp/routing.rs:127`.

### Keeper credentials, `Permissions::for_keeper()`, and single-cutover `PERMISSIONS_VERSION` 3 -> 4

Mirroring `Permissions::for_channel_manager()` (`crates/ants-proto/src/permissions/services.rs:73-105`):

- **Identity & credential kind:** Add `Kind::Keeper` (`crates/ants-operator/src/credentials/issued.rs`) and `CredsKind::Keeper`
  (`crates/ants-daemon/src/secrets/creds.rs`), issued by `ants auth keeper [--dir DIR] [--out FILE] [--store-key]`
  (default `<dir>/keeper.creds`) and renewable via `ants enroll renew` / `renewal.rs`.
- **Dedicated inbox:** Replace hardcoded `ENROLL_INBOX` in `for_reactions_responder`, `for_trail_keeper`,
  `for_team_keeper`, and `for_task_keeper` with `KEEPER_INBOX = "_INBOX.keeper"` (from `inbox_prefix(&UserId::keeper())`),
  so `CredsKind` cleanly distinguishes `Keeper` from `EnrollApprover`.
- **`Permissions::for_keeper(hub_buckets: bool)`:** Composes:
  - Self-renewal & heartbeat: `subject::renew("keeper")`, `subject::renew_reply("keeper")`,
    `subject::keeper_serving()` (`WEBHOOKS_BUCKET` key `keeper_serving_key() = "keeper.serve"`, mirroring
    `channel_manager_serving_key()`), `$JS.API.CONSUMER.INFO.{STREAM}.{inbox_consumer(&UserId::keeper())}`.
  - `for_reactions_responder()`, `for_trail_keeper()`, `for_team_keeper()`, and `for_task_keeper()` (with
    `subject::inbox_from(&UserId::keeper())`).
  - `for_bucket_keeper()` (`$JS.API.INFO`, `$JS.API.STREAM.{CREATE,UPDATE}.{KV_ants_colony, KV_ants_presence}`) only
    when `hub_buckets == true` (hub-connected keepers); omitted on leaf uplinks (`ants auth leaf --keeper`).
  - Holds **no** `DEVICES_BUCKET`, **no** enrollment/login/ant-request rights, **no** `STREAM.UPDATE.{ANTS,LINKS,FILES}`,
    and **no** `ACCOUNT_HOLDER_KEY`.
- **What `ants signer` sheds:** `auth/short_lived.rs:70-90` (`signer_creds` / `signer_permissions`) drops
  `for_reactions_responder`, `for_trail_keeper`, `for_team_keeper`, `for_task_keeper`, and `for_bucket_keeper`, keeping
  only `for_enroll_approver`, `for_account_holder`, and (for self-hosted) `for_registrar`.
- **Single-cutover `PERMISSIONS_VERSION` 3 -> 4 rule:** `v0.12.0` shipped `PermissionsVersion(3)`
  (`crates/ants-proto/src/permissions.rs:108`). Task 1 (`for_keeper`, `UserId::keeper()`, `ants auth leaf --keeper`) and
  Task 3 (`ants_proto::accounts`, `ants-person:` tag, `for_directory_reader`, and any `for_forge` adjustment) **must
  land under one single `PermissionsVersion(3) -> PermissionsVersion(4)` bump, with no `ants` release cut between
  Task 1 and Task 3**, and **`quang` signs off the release carrying the bump**.

### Hosted multi-tenant keeper pool (`ants host keeper`)

Running one OS process per hosted colony (~8–10 MB RSS each) does not scale to 1,000+ personal colonies (Principle 6).
`ants host keeper` runs as a horizontally shardable multi-tenant pool holding **zero account keys**:

- **Per-colony isolation:** Opens one isolated `async_nats::Client` per colony using that colony's `keeper` JWT
  (signed by `ants host signer` for the keeper service's registered public NKey `U_keeper` — no private key travels),
  spawning the four keeper loops (`tasks`, `teams`, `trails`, `reactions`) + `keep_in_memory` under a per-colony
  `AbortOnDrop` handle with zero shared mutable state across colonies.
- **Hosted channel manager (`chanadm::serve`):** Hosted colonies also need channel management (`manage_channel`,
  task-board channel joins). Rather than adding a fifth host process, `ants host keeper` also runs `chanadm::serve` per
  hosted colony on a distinct per-colony `channel-manager` JWT (signed to the keeper's `U_chanmgr` public NKey,
  preserving `UserId::channel_manager()` separation). Self-hosted colonies keep `ants channel serve` separate as today.
- **Memory & background work bounds (target budget measured in Task 7):**
  1. **Idle `View` eviction:** After 10 minutes without `taskadm` or forge activity, drop `tasks::keeper::State.view`
     and `answered` (rebuilt lazily via `DirectKv` on the next request).
  2. **Jittered skip-when-clean `REPAIR`:** Jitter the 60 s `REPAIR` timer per colony and skip rewriting
     `ants_task_queue` when `ants_tasks` `last_seq` is unchanged and no deferred task is due.
  3. **Back off absent forge buckets:** Replace the fixed 3 s retry loop in `tasks/keeper/forge/waits.rs:44` with
     exponential backoff (3 s -> 5 min) when `ants_forge_state` / `ANTS_FORGE` do not yet exist.
  4. **Jittered reconnect backoff:** Apply per-colony jittered exponential backoff on NATS disconnects so a shared-hub
     restart does not trigger a synchronized reconnect storm across all colonies' keeper and channel-manager clients.
  - Target budget is up to **1,000 idle colonies per keeper shard** (2 NATS clients per colony: keeper +
    channel-manager) under `< 350 MB` RSS; Task 7 MUST include a benchmark/load test at **`N = 200` colonies** measuring
    actual RSS and wake latency on the `current_thread` runtime to calibrate the production shard cap.
- **Lifecycle & sharding:** `ants host accounts` notifies the owning shard (`POST /internal/v1/colonies/{id}` on create
  or JWT refresh, `DELETE /internal/v1/colonies/{id}` on delete/departure — idempotent on missing colony), and
  `ants host keeper` reconciles on startup from its local registry. Shards partition colonies by consistent hash of
  `bus_pub`; because all keepers use NATS queue groups (`taskadm`, `teamadm`, `savetrail`, `reactions`, `chanadm`) and
  JetStream CAS appends, overlapping handoffs during rolling upgrades or rebalances are race-free.

### `ants doctor`, `ants setup`, and units for `ants keeper`

- **New `ants doctor` check `"keeper key isolation"` (`ants-qg9.9` acceptance):** Runs whenever `Service::Keeper` is
  installed, `keeper.creds` exists, or `auth::holds_colony(&setup.team)` is true on the machine. Checks whether the OS
  user running `ants keeper` (from systemd `User=` / launchd user / current UID for user units) can read `account.nk`
  or `store.nk` (owner/group/mode + `access(R_OK)` when same UID). Emits **`Status::Warn`** naming the readable key
  file(s) and advising running `ants keeper` under a separate OS user or machine without read access to `setup.team`.
- **Service units & `ants setup`:** Add `Service::Keeper` (`ants-keeper.service` / `ants.keeper.plist`, plus templated
  `ants-keeper@.service` matching `multi-colony.md` Task 8), `Service::Signer`, and `scripts/install-units.sh --keeper
  CREDS`. On a local single-machine hub (`ants setup`), automatically issue `keeper.creds` and install/start
  `Service::Keeper` alongside `Service::Daemon` so boards, teams, trails, and reactions work without running
  `ants signer`. Update `doctor/{services,tasks,teams,ants,colony}.rs` and `release/versions.rs` to report `ants keeper`
  and `keeper_serving_key()`.

---

## The accounts service (`ants host accounts`) and identity check

### Generic identity check (Option A, `ants-7yv`)

A single internal module (`crates/ants-operator/src/oidc/` — shared between `ants host accounts` and self-hosted `ants signer`)
implements all three providers using workspace `hyper`, `tokio-rustls`, and `ring` (zero new crypto or HTTP crates):

1. **Generic OIDC verifier (Google and Apple):**
   - Authorization Code flow with PKCE (`S256` via `ring::digest::SHA256`), HMAC-SHA256 signed `state` (binding
     `state_id`, `provider`, `purpose`, optional `colony` `bus_pub`, `expires_at`), and random `nonce`.
   - Caches provider JWKS by `kid` (refreshing on unknown `kid` with rate-limited cooldown) and verifies ID-token
     signatures using `ring::signature` (`RSA_PKCS1_2048_8192_SHA256` for RS256 and `ECDSA_P256_SHA256_FIXED` for
     ES256).
   - Strictly validates `iss`, `aud == client_id`, `exp` (with <= 60 s skew), `nonce` match, and non-empty `sub`.
   - **Google specifics:** Standard `GET` callback (`response_mode=query`), scope `openid` (plus `email` only for
     self-hosted colonies that enable `email_domains` or Workspace `hd`; hosted sign-up requests `openid` only so zero
     email PII is even fetched).
   - **Apple specifics:** Supports both `GET` (`query`, when no scope beyond bare `openid` is requested) and `POST`
     (`application/x-www-form-urlencoded`, `response_mode=form_post`, required by Apple whenever `email`/`name` scope is
     requested). Signs the short-lived ES256 `client_secret` JWT (<= 5 min TTL) using `ring::signature::EcdsaKeyPair`
     from the `.p8` key (`kid`, `iss = team_id`, `sub = client_id`, `aud = https://appleid.apple.com`).
   - **Apple Server-to-Server Notifications (`POST /v1/webhooks/apple`):** Verifies the signed `payload` JWT against
     Apple's JWKS (`iss == https://appleid.apple.com`, `aud == client_id`), parses `events` JSON (`sub`, `type`), and:
     - On `account-delete`: triggers person deletion for the link `(https://appleid.apple.com, sub)` (idempotent if
       already deleted).
     - On `consent-revoked`: unlinks that link if another provider or a passkey remains; if Apple was the person's
       sole sign-in method,
       marks the Apple link revoked without deleting the person (any existing signed-in device can link another
       provider; see Open Question 5).
2. **GitHub OAuth verifier:**
   - Standard Authorization Code + PKCE (`S256`) + signed `state` against `github.com/login/oauth/authorize` and
     `login/oauth/access_token`, then `GET /user` with the one-shot access token to read the stable numeric `id` (stored
     as the link `("github", id.to_string())`). Requests zero scopes on the hosted service (`scope=""` — public
     profile/numeric `id` only).
3. **Zero token retention:** The authorization code, access token, refresh token, and raw ID token live strictly as
   local variables inside the callback handler and are dropped before returning. Only the link key
   `(issuer, subject)` is persisted.
4. **Link key (`ants-292.15`, quang's identity decision of 2026-12-16 in `ants-f5w`):** a provider link is keyed by
   `(issuer, subject)`, not by a closed provider name, so an enterprise OIDC issuer has a place beside Google and
   Apple and the same `sub` from two issuers is two links. An OIDC link's issuer is the canonical issuer of the
   configured provider whose ID token was verified (`https://accounts.google.com` for either form Google signs as,
   `https://appleid.apple.com`); its subject is the `sub`. GitHub OAuth, which has no ID token, stays its own kind:
   issuer `github`, which never collides with an OIDC issuer (always an `https` URL), and the numeric user id.
   `crates/ants-operator/src/oidc` yields it as `Link` (`Link::key`).

### Enterprise issuers

A colony's own issuer uses the same check with its own configuration, link table and limits:
[Enterprise OIDC and membership removal](#enterprise-oidc-and-membership-removal-ants-29223).

### Data model (`accounts.db`) and unified namespace

SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`):

- `persons(person_id TEXT PRIMARY KEY, handle TEXT UNIQUE NOT NULL, state TEXT NOT NULL, created_at INTEGER NOT NULL,
  deleted_at INTEGER)` — `person_id` is a UUIDv7 (`PersonId`), never reused.
- `namespaces(name TEXT PRIMARY KEY, kind TEXT NOT NULL, owner_id TEXT NOT NULL, state TEXT NOT NULL)` — enforces the
  single namespace shared across handles and team colony names (`docs/spec/accounts.md#persons-and-handles`).
  - **Syntax:** `[a-z0-9][a-z0-9-]{0,38}` (1–39 ASCII chars, lowercase letters, digits, hyphens, starting with
    alphanumeric; no trailing hyphen, no `--`, no `_`). This is the exact intersection of `ants_proto::UserId`
    (`a-z`, `0-9`, `-`) and `anthub`'s 39-byte account name rule (`anthub` `docs/design/accounts.md`).
  - Checked against the sole canonical reserved-names list in `ants_proto::accounts::reserved` (no host-only config
    extension, so the accounts service, `ants-web`, and `anthub` always honor the exact same list).
- `provider_links(issuer TEXT NOT NULL, subject TEXT NOT NULL, provider TEXT NOT NULL, person_id TEXT NOT NULL,
  linked_at INTEGER NOT NULL, PRIMARY KEY (issuer, subject))` — keyed by the link key, never by email; `provider` is
  the configured provider's name (`google`, `apple`, `github`), which `GET /v1/me` lists and `DELETE
  /v1/providers/{provider}` names.
- `colonies(colony_id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, bus_pub TEXT UNIQUE,
  store_pub TEXT UNIQUE, creator_person_id TEXT NOT NULL, state TEXT NOT NULL, saga_step TEXT NOT NULL,
  created_at INTEGER NOT NULL, deleted_at INTEGER)` — `kind ∈ {'personal', 'team'}`; `state ∈ {'provisioning',
  'active', 'exporting', 'suspended', 'deleting', 'deleted', 'departed', 'failed'}`.
- `colony_members(colony_id TEXT NOT NULL, person_id TEXT NOT NULL, role TEXT NOT NULL, joined_at INTEGER NOT NULL,
  generation INTEGER NOT NULL, PRIMARY KEY (colony_id, person_id))` — `role ∈ {'owner', 'member'}`. Personal colonies
  have a single row (`role = 'owner'`) and reject inserts of any second person.
- `member_generations`, `removals`, `enterprise_accounts`, `colony_issuers(colony_id PRIMARY KEY, config_id, …)` and
  `enterprise_links(colony_id, issuer, subject, person_id, directory_id, linked_at, PRIMARY KEY (colony_id, issuer,
  subject), UNIQUE (colony_id, issuer, person_id))` — [Enterprise OIDC and membership
  removal](#enterprise-oidc-and-membership-removal-ants-29223).
- `invitations(invite_id TEXT PRIMARY KEY, colony_id TEXT NOT NULL, token_hash BLOB UNIQUE NOT NULL,
  outside INTEGER NOT NULL, created_by TEXT NOT NULL, max_uses INTEGER NOT NULL, uses INTEGER NOT NULL, expires_at
  INTEGER NOT NULL, revoked_at INTEGER, created_at INTEGER NOT NULL)` — stores only `SHA-256(token)` (256-bit random
  token).
- `auth_states(state_id TEXT PRIMARY KEY, provider TEXT NOT NULL, device_pub TEXT NOT NULL, purpose TEXT NOT NULL,
  colony_bus_pub TEXT, pkce_verifier TEXT NOT NULL, nonce TEXT, expires_at INTEGER NOT NULL,
  consumed INTEGER NOT NULL)` — 10-minute TTL, single-use. No return path is stored: it is always `/auth/done`.
- `redeem_codes(code_hash BLOB PRIMARY KEY, device_pub TEXT NOT NULL, provider TEXT NOT NULL, issuer TEXT NOT NULL,
  subject TEXT NOT NULL, purpose TEXT NOT NULL, colony_bus_pub TEXT, checked_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL, consumed INTEGER NOT NULL)` — 120-second TTL, single-use.
- `signup_tokens(token_hash BLOB PRIMARY KEY, device_pub TEXT NOT NULL, provider TEXT NOT NULL, issuer TEXT NOT NULL,
  subject TEXT NOT NULL, invite_token_hash BLOB, checked_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
  consumed INTEGER NOT NULL)` — 10-minute TTL, bound to `device_pub`.
- `pairing_sessions(pair_id TEXT PRIMARY KEY, user_code TEXT UNIQUE NOT NULL, terminal_pub TEXT NOT NULL,
  terminal_xkey TEXT NOT NULL, label TEXT, requested_admin INTEGER NOT NULL, colony_hint TEXT, state TEXT NOT NULL,
  pending_colony_bus_pub TEXT, pending_admin INTEGER, pending_by_person_id TEXT,
  pending_by_device_pub TEXT, fresh_checked_at INTEGER, approved_colony_id TEXT,
  approved_admin INTEGER, issued_jwt TEXT, denied_reason TEXT, failed_lookups INTEGER NOT NULL,
  expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL)` — 10-minute TTL (`PAIRING_TTL = 600s`), single-use.
- `export_sessions(export_id TEXT PRIMARY KEY, colony_id TEXT NOT NULL, owner_person_id TEXT NOT NULL,
  user_code TEXT UNIQUE NOT NULL, recipient_xkey TEXT, confirm_challenge TEXT, state TEXT NOT NULL,
  expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL)` — 15-minute TTL for two-phase key export.
- `registered_services(service_id TEXT PRIMARY KEY, user_pub TEXT NOT NULL, role TEXT NOT NULL,
  updated_at INTEGER NOT NULL)` — host-registered services (such as `anthub`) whose public `U…` keys receive `for_forge`
  JWTs on colony create, before expiry, on role/`PERMISSIONS_VERSION` change, and on key rotation.
- `record_seqs(counter_key TEXT PRIMARY KEY, last_seq INTEGER NOT NULL)` — strictly monotonic counter per logical
  entity (`colony:<bus_A>`, `person:<person_id>`, `service:<service_id>:<bus_A>`), incremented once per mutation inside
  the same SQLite transaction as `outbox` and stamped identically on both the KV write(s) and the stream event(s) of
  that mutation; never reset across record-signing key rotation.
- `outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, idempotency_key TEXT UNIQUE NOT NULL, target TEXT NOT NULL,
  record_key TEXT NOT NULL, payload BLOB NOT NULL, published_at INTEGER)` — written in the same SQLite transaction as
  every domain mutation; a background publisher drains unacknowledged rows to `accounts-bus` and sets `published_at`
  **only after JetStream ack**.
- `rate_windows(bucket TEXT PRIMARY KEY, count INTEGER NOT NULL, window_start INTEGER NOT NULL)` + bounded in-memory
  token buckets for per-IP / per-person burst and daily sign-up caps, plus nonces table/ring for 240 s request-replay
  deduplication.

### Atomic colony lifecycle sagas and crash recovery

1. **Provisioning (personal colony at sign-up, or team colony creation):**
   - `reserved` (`accounts.db` tx): validate syntax, reserved list, namespace uniqueness, and quota (1 personal colony;
     proposed operational default `max_team_colonies = 5` per person, host-configurable in `accounts.toml`); insert
     `colonies(state='provisioning', saga_step='reserved')`.
   - `keys_created`: `ants host signer` `POST /internal/v1/colonies/{id}/create` (idempotent) -> `{ bus_pub, store_pub,
     host_spec }`.
   - `accounts_pushed`: `ants host operator` `POST /internal/v1/accounts` (idempotent) -> pushes `store` then `bus` with
     tier `ColonyLimits`.
   - `bootstrapped`: `ants host signer` `POST /internal/v1/colonies/{id}/bootstrap` -> runs `hub::init`, writes creator
     `HumanEntry`, signs browser device JWT, keeper JWT, channel-manager JWT, and registered-service `for_forge` JWTs.
   - `keeper_attached`: `ants host keeper` `POST /internal/v1/colonies/{id}` -> starts colony keeper + channel manager.
   - `active` (`accounts.db` tx): mark `state = 'active'`, insert `colony_members`, enqueue signed `HandleEntry` (for
     personal), `ColonyEntry`, `ColonyMembership`, `ColonyCreated`, and `ServiceCredsIssued` records into `outbox` (in
     stream order: `ColonyCreated` before `ServiceCredsIssued`).
   - **Startup reconciliation & rollback:** On restart, `ants host accounts` resumes any row in `provisioning`,
     `deleting`, or `exporting`. Transient failures retry with backoff; permanent failures compensate in reverse
     (`keeper DELETE` -> `operator DELETE` -> `signer DELETE` -> release namespace row -> mark `failed`).
2. **Colony deletion (owner delete or person-deletion cascade — fully idempotent across crashes):**
   - Every step is safe to retry if the process crashes between steps:
     1. Mark `state = 'deleting'` in `accounts.db`.
     2. `keeper DELETE /internal/v1/colonies/{id}` (succeeds on missing colony).
     3. `signer POST /internal/v1/colonies/{id}/drain` (succeeds on already-drained or missing colony).
     4. `operator DELETE /internal/v1/accounts/{bus_pub}` (revokes `"*"`, awaits `$JS.API.ACCOUNT.PURGE.<store_A>`,
        issues `CLAIMS.DELETE`; succeeds on already-deleted account).
     5. `signer DELETE /internal/v1/colonies/{id}` (wipes encrypted seeds, `issued`, `revoked`; succeeds on missing
        colony).
     6. `accounts.db` tx marks `deleted` and enqueues signed `ColonyEntry { state: Deleted }`,
        `ColonyMembership { members: [] }`, and `ColonyDeleted { reason: Deleted }` (plus `HandleEntry { state: Deleted }`
        and `PersonDeleted` on person cascade) into `outbox` using deterministic `idempotency_key`s so retries never
        duplicate events.
   - *(Soft-delete readiness for Open Question 4: if quang chooses 30-day soft deletion, the state machine inserts
     `state = 'suspended'` with `purge_after = now + 30d` after detaching the keeper and pushing `"*"` revocation on
     `bus`/`store`, running steps 4–6 only once `purge_after` elapses.)*
3. **Periodic forge & keeper credential re-signing loop:** Runs hourly (and immediately on `ants host accounts` startup
   or `register-service` update): scans `registered_services` and active colonies; whenever a published `for_forge` JWT
   is within **15 days** of expiry (half of the 30-day TTL), its `permissions_version < PERMISSIONS_VERSION`, or the
   service's registered `user_pub` changed, calls `ants host signer` `sign-service` and writes a new signed
   `ServiceCreds` + `ServiceCredsIssued` event into `outbox`. Repeats the same refresh for `ants host keeper` JWTs via
   internal RPC.

### Test mode for `ants-web` headless runs (`ants-404`)

`ants host accounts --test-mode --config FILE` ships in the `ants` binary (built with `--features host`, or in a
dedicated test build published with the `ants` release for `ants-web`'s headless harness):

- **Hard production safety gate:** Startup **refuses** `--test-mode` with a non-zero exit if:
  1. `listen` (the accounts service's own HTTP listen address, e.g., `127.0.0.1:8787`) is not strictly loopback
     (`127.0.0.1` or `[::1]`), OR
  2. any real OAuth/OIDC client secret or Apple `.p8` key file is configured (the Apple domain-association file is
     public and allowed, so the headless run covers both its `200` and its `404`), OR
  3. `public_origin` (the **web page's loopback origin**, e.g., `http://127.0.0.1:4173`, which CORS
     `Access-Control-Allow-Origin` and `/auth/done` + `/auth/error` redirects use — distinct from `listen`) is not
     loopback (`http://127.0.0.1:...` or `http://localhost:...`).
- **Built-in stub providers (zero consent page, deterministic identity selection):** Serves local stub Google OIDC,
  Apple OIDC (including `response_mode=form_post`), and GitHub OAuth endpoints backed by ephemeral in-memory test
  signing keys. Each stub redirects back immediately with **no interactive consent UI**, selecting the identity
  `{ sub, email?, display? }` deterministically in one of two ways:
  - `POST /__test/next-identity { "provider": "google"|"apple"|"github", "sub": "...", "email": "...", "display": "..." }`
    (enqueues the next identity for that provider, so production `/v1/auth/start` URLs need zero test-only parameters);
    OR
  - optional `login_hint` query parameter on `GET /v1/auth/start` (accepted only in `--test-mode`, useful for parallel
    tests).
- **Simulated Apple S2S webhooks:** `POST /__test/apple-event { "event_type": "account-delete"|"consent-revoked",
  "sub": "..." }` signs and dispatches a valid stub Apple Server-to-Server notification JWT to `/v1/webhooks/apple`.
- **Clock control:** Exposes loopback-only `POST /__test/clock { "advance_secs": N }` and `{ "set_unix": T }` so
  `ants-web` tests can deterministically exercise stale fresh checks (`> 5m`), `ClockSkew`, pairing expiry (`> 10m`),
  and invitation expiry (`> 7d`).

---

## Passkeys (WebAuthn) at the accounts service

`docs/spec/accounts.md` lets a person sign up, sign in and recover with a passkey beside Google, Apple and GitHub, the
accounts service keeping only its public key (quang, 2026-12-16, `ants-f5w`). A passkey is one more way through the
same identity check: its ceremony ends in the same one-time redeem code a provider's callback ends in, and everything
after it (`POST /v1/auth/redeem`, the purposes, the proof of possession, `needs_handle`, `no_colonies`, fresh checks)
is unchanged. This ceremony belongs to hosted accounts. Provider-free approval uses local credentials
(ants-f5w, 2026-12-20) and requires no passkey at `ants signer`.

### What a passkey is to the service

- **A sign-in method of a person, like a provider link.** A person has zero or more provider links and zero or more
  passkeys, and needs at least one of either: `409 LastProvider` now means the last provider *or passkey*. A passkey
  resolves to its person by its credential id, as a provider link does by its link key `(issuer,
  subject)`; it never carries or needs an email.
- **Discoverable, user-verified, unattested.** Every passkey is created with `residentKey: "required"` and
  `userVerification: "required"`, so sign-in needs no handle typed and proves both the authenticator and its unlock
  (biometric or PIN). Attestation is `none`: the host accepts any authenticator, synced (iCloud Keychain, Google
  Password Manager, 1Password) or device-bound (a security key), and keeps no attestation roots. Algorithms offered:
  ES256, EdDSA, RS256.
- **The relying party is the shared origin.** `rp.id` is the shared origin's host (`accounts.toml` `[passkeys]
  rp_id`, defaulting to the host of `public_origin`), and every ceremony checks `clientDataJSON.origin ==
  public_origin` exactly. The page runs the ceremony on the shared origin and sends its JSON to the accounts API on
  `https://accounts.<domain>`; WebAuthn needs nothing from the API's origin. **`rp_id` is permanent:** changing it
  strands every passkey, so passkeys go live only once the shared domain is settled (Open Question 7), and
  `docs/operations.md` says so. There are no Related Origin Requests (no `/.well-known/webauthn`): passkeys work on
  the shared origin only, and a self-hosted colony's page offers none.
- **One WebAuthn user handle per person.** `user.id` is a random v4 UUID (16 bytes, the `user_unique_id: Uuid`
  `webauthn-rs` takes and parses back from an assertion) kept on the person (`persons.webauthn_user_id`), never the
  `person_id`, so a password manager groups a person's passkeys and replaces one on re-registration without
  the handle or id leaking into it. `user.name` and `user.displayName` are the handle.
- **Zero PII on the bus.** Passkeys stay in `accounts.db`: no published record, JWT or `ants-proto` type carries a
  credential id or public key.

### The library: `webauthn-rs`

Ceremonies go through `webauthn-rs` 0.6 (kanidm; the `Passkey` API: `start_passkey_registration` /
`finish_passkey_registration`, `start_discoverable_authentication` / `finish_discoverable_authentication` for sign-in,
`start_passkey_authentication` / `finish_passkey_authentication` for fresh checks), per the spec's established
libraries rule. Since 0.6 it is pure Rust on RustCrypto (`crypto-glue`), no OpenSSL, so `deny.toml`'s rustls-only ban
holds. It is compiled only into `ants host accounts` (Cargo feature `host`): the user binary and `ants daemon`'s
footprint are untouched. Features: `danger-allow-state-serialisation` (the ceremony state is kept server-side in
`accounts.db` between the two calls, so a restart or another instance finishes it; it is never sent to the browser)
and `conditional-ui` (autofill sign-in). Two checks gate it, carried by `ants-292.17`, which revises invariant 1 and
names every identity crate:

- **License.** `webauthn-rs`, `webauthn-rs-core`, `webauthn-rs-proto`, `webauthn-attestation-ca` and `crypto-glue`
  are MPL-2.0, which `deny.toml` does not allow. MPL-2.0 is file-level copyleft: using the crates unmodified only
  obliges keeping their source available, which crates.io does. The proposal is a scoped `[licenses] exceptions`
  entry for those five crates, as `monty` has for Python-2.0.1, which is quang's to allow (Open Question 12).
- **Fallback.** If MPL-2.0 is refused, `webauthn_rp` (MIT OR Apache-2.0, relying-party only, RustCrypto `p256`,
  `ed25519-dalek`, `rsa`) has the same ceremonies with less adoption; the service's passkey module is the only code
  that names the crate, so the swap stays inside it.

### Data model (`accounts.db`)

- `persons` gains `webauthn_user_id BLOB UNIQUE` (a random v4 UUID, 16 bytes; set by the redeem or signup that binds the
  person's first passkey).
- `passkeys(credential_id BLOB PRIMARY KEY, person_id TEXT NOT NULL REFERENCES persons, passkey BLOB NOT NULL,
  label TEXT NOT NULL, aaguid BLOB, backup_eligible INTEGER NOT NULL, backed_up INTEGER NOT NULL,
  created_at INTEGER NOT NULL, last_used_at INTEGER)` — `passkey` is `webauthn-rs`'s serialized `Passkey` (public
  key, algorithm, signature counter); `aaguid` is the authenticator's AAGUID from the registration's authenticator
  data, kept only when non-zero (some managers send zeros with attestation `none`) and sent as a UUID string, so the
  page can name the manager holding it; `backed_up` and the counter are updated on each use. Deleting the person
  deletes its passkeys.
- `passkey_ceremonies(state_id TEXT PRIMARY KEY, kind TEXT NOT NULL, purpose TEXT NOT NULL, device_pub TEXT NOT NULL,
  colony_bus_pub TEXT, person_id TEXT, user_id BLOB, handle TEXT, invite_token_hash BLOB, state BLOB NOT NULL,
  expires_at INTEGER NOT NULL, consumed INTEGER NOT NULL)` — `kind ∈ {'register', 'authenticate'}`; `state` is the
  serialized `PasskeyRegistration` or authentication state holding the challenge; 5-minute TTL, single-use, `state_id`
  128 random bits. It plays the part `auth_states` plays for providers. Signed-out page loads write it, so a periodic
  sweep (`[passkeys] sweep`, default 10 min) deletes rows `WHERE expires_at <= now OR consumed`, and does the same for
  `auth_states`, `redeem_codes` and `signup_tokens`.
- `redeem_codes` and `signup_tokens` take `provider = 'passkey'`, `issuer = 'passkey'` (never an `https` OIDC issuer nor
  `github`) and `subject = <credential id, base64url>`, which the redeem resolves through `passkeys`, not
  `provider_links`, and gain `pending_passkey BLOB` and `pending_user_id BLOB`: a passkey registered for `signup` or
  `link` is held there, verified but bound to no one, with the ceremony's `user.id`, and inserted into `passkeys` only
  by the redeem or signup transaction that binds it. `verify` copies both from the consumed ceremony into the redeem
  code, the `signup` redeem copies them into the signup token, and signup sets `persons.webauthn_user_id` from
  `pending_user_id`. `link` options mint a new v4 UUID when the person has none; the `link` redeem sets it with `UPDATE
  persons SET webauthn_user_id = ? WHERE person_id = ? AND webauthn_user_id IS NULL` in the binding transaction, then
  binds the passkey only if the stored `webauthn_user_id` equals `pending_user_id`, so of two concurrent first links one
  wins and the other's redeem answers `400 PasskeyRejected`. A signup token is consumed only by a signup that succeeds,
  so it carries both across a `409 Taken` retry. An unredeemed one expires with its code; the orphan left in the
  password manager signs in to nothing.

### Ceremonies over the HTTP API

Two calls replace the provider's redirect, then the page redeems as after any callback. The page passes WebAuthn's
standard JSON through untouched (`PublicKeyCredential.parseCreationOptionsFromJSON` /
`parseRequestOptionsFromJSON` and `credential.toJSON()`, WebAuthn Level 3), so neither `ants_client::accounts` nor
`ants-web` parses CBOR or names a WebAuthn crate.

1. `POST /v1/auth/passkey/options { purpose, device_key, colony?, handle?, invite_token?, label? }` → `{ state_id,
   options, expires_at }`. The purpose picks the ceremony:

   | Purpose | Ceremony | Auth | `options` |
   | --- | --- | --- | --- |
   | `signup` (new; takes `handle`, optional `invite_token`) | create | Public, rate-limited | Creation options, a new random `user.id`, `user.name = handle`; `handle` is checked (syntax, reserved, free) but not held |
   | `link` | create | Device-signed (existing key) | Creation options with the person's `user.id` (a new one when the person has none), `excludeCredentials` = the person's passkeys |
   | `signin`, `invite:<token>` | get | Public, rate-limited | Request options with empty `allowCredentials` (discoverable; the page may run it as conditional UI) |
   | `fresh:*` | get | Device-signed (existing key) | Request options with `allowCredentials` = the caller's person's passkeys; `404 NotFound` if it has none |

   `device_key` is bound into the ceremony as `start` binds it into `state` for providers; `colony` is the `signin`
   target as on `start`.
2. The browser runs `navigator.credentials.create` or `.get`.
3. `POST /v1/auth/passkey/verify { state_id, credential }` → `{ code }`, the same 120-second single-use redeem code
   `/auth/done#code=` carries. The service consumes the ceremony, then verifies with `webauthn-rs`: challenge, origin,
   `rp.id` hash, user verification, signature, and the counter (a counter that goes backwards on a non-zero counter is
   refused). For `get`, the credential id must be on file (`404 UnknownPasskey` otherwise, and the page calls
   `PublicKeyCredential.signalUnknownCredential` so the manager drops it), and the assertion's `userHandle` must be
   present for `signin` and `invite:<token>` and, whenever present, equal the owner's `persons.webauthn_user_id`
   (WebAuthn §7.2 step 6; `webauthn-rs` returns the handle and leaves the comparison to the service), else
   `400 PasskeyRejected`; the counter, `backed_up` and
   `last_used_at` are written in the same transaction that issues the code. For `create`, the verified passkey goes
   into the code's `pending_passkey`. Failures answer `400 PasskeyRejected` (or `410 Expired` for a consumed or
   expired ceremony), with the detail only in the service's log.
4. `POST /v1/auth/redeem` as today, with the same PoP by `device_key` and, for `link` and `fresh:*`, the same
   device-signed headers:
   - **`signin` / `invite:<token>`:** the passkey names the person; the outcome is that of a known provider identity
     (`ColonyCredentials`, `no_colonies`, or the team colony for an invitation). An unknown person cannot occur: the
     credential was found in step 3.
   - **`signup`:** `{ status: "needs_handle", signup_token, invite_token? }` as for a new provider identity;
     `POST /v1/auth/signup` creates the person (with the ceremony's `webauthn_user_id`), its passkey and its personal
     colony in one transaction, and joins the invitation if any. If the handle was taken meanwhile it answers
     `409 Taken`, the person picks another, and the page renames the passkey in the manager with
     `PublicKeyCredential.signalCurrentUserDetails`.
   - **`link`:** inserts the passkey for the caller's person and answers `{ status: "passkey_added", credential_id }`;
     a credential id already on file answers `409 Conflict`. Like linking a provider, it takes only the device's
     signature, so a stolen device key could add a sign-in method that outlives the device's revocation; whether
     adding a method takes a fresh check is put under Open Question 11, and until then `GET /v1/me` shows every
     method so the person removes one not theirs.
   - **`fresh:*`:** the passkey's person must be the caller's (`403 IdentityMismatch`), and `now - checked_at <= 300s`
     as for providers. For `fresh:pair:<pair_id>`, record only proof of authentication for the pending
     non-web approver. Neither registering a passkey nor redeeming an assertion grants admin or issues the terminal
     credential. The approving terminal must finish the decision below.

**Recovery** is `signin` with a passkey on a new browser, as with a provider
(`docs/spec/accounts.md#devices-and-terminals`): it revokes nothing; the person pairs devices and revokes the lost ones
from the device list. A synced passkey survives the loss of every device; a device-bound one does not, so `GET /v1/me`
reports `backup_eligible` per passkey and the page warns a person whose only methods are device-bound passkeys.

Renaming a passkey (`PATCH /v1/passkeys/{credential_id} { label }`) is left for later; the label is set once, by the
page, at `options`.

**Removing a passkey:** `DELETE /v1/passkeys/{credential_id}` (device-signed; `credential_id` base64url) checks
`404 NotFound` and `409 LastProvider` first, then answers `202 { status: "needs_fresh_check", purpose:
"fresh:unlink-passkey:<credential_id>" }` under the same pending toggle as unlinking a provider (Open Question 11), or
`200 { status: "passkey_removed", credential_id }`. Removing it on the host does not remove it from the manager: the
page calls `PublicKeyCredential.signalAllAcceptedCredentials` with the remaining ids.

**Other rules that count sign-in methods** now count passkeys: Apple's `consent-revoked` unlinks Apple when another
provider *or passkey* remains, and Open Question 5's "no provider left" means no provider and no passkey.

**Sign-up abuse.** A provider account costs an attacker something; a software authenticator mints passkeys for free, and
each sign-up provisions a colony. Passkey sign-ups therefore have their own caps in `accounts.toml` (`[passkeys]
signups_per_ip_per_day`, default 3, and `signups_per_day`, a host-wide cap, default 200), beside the existing per-IP
sign-up limits. `options` and `verify` for `signup`, `invite:<token>`, `link` and `fresh:*` share the auth start's
per-IP buckets. A `signin` ceremony provisions nothing, and conditional UI fetches `signin` options on every signed-out
page load and again before each `expires_at` while the page is visible (about 12 an hour per open tab), so `signin`
options count against their own per-IP bucket (`[passkeys] signin_options_per_ip_per_hour`, default 120): `signin`
`options` and its `verify` count only there, never against the auth start's buckets or the sign-up caps, so an open tab
cannot use up provider sign-in for its address; every `options.timeout` equals the ceremony's 5-minute TTL. All these
caps are operational defaults, as Open Question 8's. The per-IP sign-up cap can turn away real people behind
carrier-grade NAT, who then sign up with a provider (the page shows `RateLimited` at `options` and points to one). The
host-wide cap trades availability for cost: sign-ups from many addresses can use it up and turn away real passkey
sign-ups until the next day (provider sign-ups are unaffected). `docs/operations.md` states both trade-offs beside the
settings.

### Contract additions

- **HTTP API:** `POST /v1/auth/passkey/options`, `POST /v1/auth/passkey/verify`, `DELETE /v1/passkeys/{credential_id}`;
  `GET /v1/me` adds `passkeys: [{ credential_id, label, aaguid?, created_at, last_used_at, backup_eligible,
  backed_up }]` and `passkey_user: { rp_id, user_id } | null` (`user_id` base64url of `persons.webauthn_user_id`, null
  while the person has none), which the page needs for `signalAllAcceptedCredentials` after a removal or a sign-in
  and for `signalCurrentUserDetails`, outside any ceremony;
  purposes add `signup` and `fresh:unlink-passkey:<credential_id>`. CORS is unchanged (`POST` and `DELETE` are
  already allowed).
- **`ants_client::accounts`:** `passkey_options(...) -> HttpRequest<PasskeyOptions>` (`state_id`, `options` as
  `serde_json::Value`, `expires_at`), `passkey_verify(state_id, credential: serde_json::Value) ->
  HttpRequest<RedeemCode>`, `remove_passkey(credential_id)`, `Me::passkeys`, `Me::passkey_user`; `Action::PasskeyAdded {
  credential_id }` and `Action::PasskeyRemoved { credential_id }`; `AccountsErrorKind::UnknownPasskey` and
  `PasskeyRejected`. No new signing bytes: the redeem and signup proofs are unchanged. It stays `wasm32`-clean with no
  WebAuthn dependency.
- **Pairing in `ants_client::accounts`.** `lookup_pair` returns `PairDetails` with
  `pending_check: Option<PendingCheck>`. Both fields of `PendingCheck { purpose: String, bus_pub: String }`
  are required. Provider and passkey redeem both decode `{ "status": "fresh_recorded" }` as
  `Redeem::Action(Action::FreshRecorded)`. Only a successful approval returns `Action::Approved` and
  only `Poll::Approved` carries the new terminal's credentials.
- **Test mode (`ants-404`):** nothing is stubbed; `ants-web`'s headless runs use Chromium's virtual authenticator
  (CDP `WebAuthn.addVirtualAuthenticator`). An IP address is never a valid `rp.id`, so passkey tests need
  `public_origin` on `http://localhost:<port>` (`rp_id = "localhost"`), which test mode already allows; `/__test/clock`
  ages ceremonies and codes alike.
- **`ants doctor`** (host config, beside the `allowed_origins` check of `ants-9lt`): warns when `[passkeys] rp_id` is
  neither the host of `public_origin` nor a registrable suffix of it, is a public suffix, or is an IP address.

---

## Enterprise OIDC and membership removal (`ants-292.23`)

An enterprise's own OIDC issuer is optional, per colony, in both deployment modes (quang, 2026-12-20, `ants-f5w`,
spec PR #427). A colony without one is unchanged. Three questions stay separate, each with its own owner and record:

| Question | Answered by | When | Its record |
| --- | --- | --- | --- |
| Who is this? | The issuer, through the identity check | Sign-in and linking only | The enterprise link |
| Is the person a member of this colony? | The colony: its owner's invitation, or its operator's policy | Joining and removal | The grant and its generation |
| May this device act now? | The colony's signer, from its own records | Issuance, renewal, every request | Issued keys, revocations and the fence |

A link grants nothing. A provider's silence removes nothing. A removal, once recorded, needs no provider, no renewal
and no further notice to take effect.

### Trust boundaries

1. **The issuer speaks for one colony.** Whoever controls it can sign in there as anyone linked to it there. A hosted
   team's owner chooses the issuer URL, so to the host it is untrusted input: an owner can run an issuer that signs
   any `sub`. Nothing it signs may therefore reach the person's other colonies or the person's account.
2. **Enterprise links are per colony.** They live in `enterprise_links`, keyed by `(colony, issuer, subject)`, never in
   `provider_links`. A host-wide sign-in never consults them, and two teams using one issuer hold two links.
   They never count as a sign-in method (`LastProvider`) and never recover a person.
3. **Credentials from an enterprise sign-in are colony-only.** Today any hosted device JWT of a person authenticates
   person-level calls and enrolls a browser in the person's other colonies. A JWT that rests on a team's issuer must
   not. It carries `COLONY_ONLY_TAG = "ants-colony-only"`, recorded in `issued` and copied by every renewal.
   - The accounts service accepts it only on routes of the colony that issued it. `GET /v1/me` answers with the person
     and that colony alone. Every other person-level call, and enrollment in another colony, is `403 ColonyOnly`.
   - Every human key that rests on an existing credential inherits `colony_only` from it, in the signer's transaction:
     a renewal, a pairing (`sign-human` names the approver's key, which must be live) and an admin terminal's own
     enrollment (`Proof::Admin`), which never asks the accounts service. None of them can launder it.
   - Anthub refuses it where a person accepts an invitation addressed to the person. Inside the colony it has the
     device's ordinary rights.
4. **The enterprise cannot take the colony.** Exporting keys, deleting the colony, changing owners and changing the
   issuer take a device that is not colony-only, and their fresh check takes a host-wide provider or passkey. The
   issuer can satisfy `fresh:pair:<id>` for a device of its own colony, under the unchanged admin rules (never a web
   device, the initiating approver only).
5. **A notice can only remove.** The credential that authenticates notices admits nobody, restores nobody and reads
   nothing about members the enterprise did not send itself.
6. **Self-hosted.** The operator holds the account key and chooses the issuer, so points 3 and 4 have no other colony
   or person to protect. Points 1, 2 and 5 hold as written.

### Configuration and owner authority

One issuer per colony. Both modes read the same fields, in `crates/ants-operator/src/enterprise/`:

| Field | Meaning |
| --- | --- |
| `issuer` | Exact `https` issuer URL. Discovery must return the same string, and every ID token's `iss` must equal it. Multi-tenant issuers (Entra's `common`, `organizations`) are refused. |
| `client_id`, `client_secret` | The client the enterprise registered for this colony. |
| `required_claims` | Claims an ID token must carry, such as `hd = "acme.example"`. Required for `https://accounts.google.com`, which otherwise signs in any Google account. |
| `directory_claim` | The claim that names the person in the provider's directory: `sub` by default, `oid` for Entra, whose `sub` differs per client. Kept beside the link as `directory_id` and never used to sign in. |
| `directory` | How the periodic check reads membership: kind, the application or group it reads, and the colony's own read-only credential. |
| `sweep` | Interval of that check, default `1h`, at least `15m`. |

- **Self-hosted:** `[registration.oidc]` in the signer's config, set by the operator, secrets as `*_file` or `*_store`
  like the other providers. `public_url` serves the callback and, where the provider can reach it, the notices.
- **Hosted:** `PUT /v1/colonies/{colony}/issuer` by an owner, with a fresh check (`fresh:issuer:<bus_pub>`). Members,
  colony-only devices and the owners of other colonies get `403`. Secrets are write-only: responses say only that one
  is set. They are encrypted in `accounts.db` with the envelope of the hosted signer under a KEK of the accounts
  service, with the colony, `config_id` and field name in the AAD.
- **Draft, then active.** An owner activates a configuration in two steps. They complete one sign-in through it, which
  proves the issuer, client and claims, and the directory must read that same account as `Present`. Then the check runs
  once for every linked member without removing anyone, and the owner confirms the list of those it would remove. Until
  then nobody else sees the configuration, and an active one stays in force. On a self-hosted signer
  `ants auth issuer` shows the state and that list, and `ants auth issuer --activate` confirms it.
- **Changing the directory is a draft too.** `directory` and `directory_claim` belong to a `directory_revision`, which
  goes through the same steps and keeps the `config_id`, so the redirect URI and notice endpoint stay. Only a new secret
  for the same credential skips this: what selects the tenant, application, group or the administrator a Google service
  account acts as is not a secret. A mistyped group shows as a list of members to remove, not as removals. A new
  `directory_claim` clears every `directory_id`. Each member's next enterprise sign-in stores the new one, and until
  then the member is `Unknown`, matches no notice and is listed as unchecked.
- **`config_id`** is a fresh UUID for each issuer, client or set of `required_claims`. It is in the redirect URI
  (`/auth/enterprise/<config_id>/callback`), the signed `state` and the notice endpoint. A separate redirect URI per
  configuration keeps one issuer from receiving a code another issued (mix-up). Work started under an old
  `config_id` is refused.
- **Changing or removing the issuer removes no member.** Links to the old issuer stop signing anyone in and stop being
  checked. The members page shows who is not linked to the current one.
- **Outbound requests** to an owner's issuer or directory (discovery, JWKS, token, directory) go through one client:
  `https` on port 443, no redirects, 15 s, 256 KiB, and every resolved address must be public, checked on the address
  actually dialled so DNS cannot change it in between. This applies to each URL discovery returns too. Per-colony
  limits keep a slow issuer from delaying others. A self-hosted signer allows private addresses, as its operator
  chose them.

### Joining and signing in

**Hosted team.** The enterprise's sign-in creates no person: a newcomer has, or makes, a host account with a provider
or a passkey, then links.

1. An owner invites, as today. While an issuer is active, an invitation asks for an enterprise link unless the owner
   marks it for an outsider (`outside: true`), such as a contractor whom the enterprise does not know. Accepting an
   outsider's invitation drops any link the person still has there, in the same transaction. By someone who is a member
   already, accepting changes nothing, so an employee cannot step out of the checks with it. A former employee can
   return, and notices and checks, which follow links, no longer concern them. Linking again, which takes a live
   enterprise sign-in, ends the exemption.
2. The person opens it signed in. Without a link, `accept` answers `409 EnterpriseLinkRequired { colony }`.
3. The page runs `GET /v1/auth/start?provider=enterprise&colony=<A>&purpose=link` from the person's own device. On
   return the service checks `state`, `config_id`, colony, `iss`, `aud`, `nonce`, `exp`, `sub` and `required_claims`,
   then stores the link. A subject linked there to another person is `409 ProviderAlreadyLinked`.
4. `accept` again adds the member with a new generation and answers `ColonyCredentials`.

Later sign-ins use `purpose=signin` with the same `provider` and `colony`. They need the link **and** a current grant,
issue colony-only credentials for that colony, and never fall back to another colony. An unknown subject gets
`403 NotLinked`, a linked person without a grant `403 NotMember`; an email that matches a member changes neither.
`GET /v1/colonies/by-name/{team}/sign-in` tells the page, unauthenticated and rate-limited, whether to offer the button.

**Self-hosted.** `ants login --provider oidc` uses the HTTPS pairing flow at `public_url`, as Google and Apple do. The
name binds to `(issuer, subject)`. A human of the colony allows it, as for any registration outside the policies of
docs/spec/colony.md. Whether the issuer's sign-in alone may admit is Open Question 13. The grant is
`Grant::Oidc { issuer }`, renewed from the signer's records.

### The grant's generation and the fence

Revoking the keys a person holds is not enough. The hosted signer already runs renewal and revocation in immediate
transactions, so a key rotated just before a removal is revoked with the rest. Issuance is the gap: the accounts
service checks membership, the removal commits and revokes, and then the delayed `sign-human` arrives and issues a
live key. The signer cannot tell it from a person who rejoined. The generation tells them apart:

- **`member_generations(colony_id, person_id, last)`** in `accounts.db` rises by one each time the person joins, and is
  never pruned while the colony exists. `colony_members.generation` holds the current one.
- **`sign-human` carries `generation`**, read in the transaction that checked the membership. The signer records it in
  `issued`. A renewal, a pairing and an admin terminal's enrollment take the generation of the key they rest on, in the
  signer's transaction. `bootstrap` signs a new colony's first owner as generation 1.
- **Every human row in `issued` has a generation**, by a `CHECK`: a `NULL` is at or below no fence and would escape it.
  Only ants, hosts and services have none. The migration gives existing human rows generation 1.
- **`member_fences(colony_id, person_id, through)`** in `signer.db` only rises. `revoke` with a `person_id` carries
  `through_generation`: one transaction raises the fence and revokes every key of the person with a generation at or
  below it. Every human issuance and renewal compares with the fence in its own transaction and refuses at or below.
  `sign-human` also refuses a generation below the highest issued to the person, which only a restored database sends.
- **Rejoining** is a higher generation, untouched by any retry of the earlier removal. This replaces the rule by which
  a retried `revoke` guesses that an unrevoked key means a rejoin.
- **The person's assistant** in that colony is revoked in the same transaction, as the self-hosted signer does and
  docs/spec/colony.md asks. The hosted signer also retires its colony identity once the operator acknowledges the push.

A self-hosted signer has one process and one directory, and gets the same order without generations. One lock on the
auth directory covers each issuance, renewal and removal. A removal first appends the withdrawal of the
name's `oidc` grant, then revokes the keys. Issuance and renewal read the withdrawal under that lock. A withdrawn
name is admitted again only by a human's approval.

### Removal: one path for every cause

A provider's notice, the periodic check, an owner's `DELETE .../members/{person_id}` and a person leaving all call the
same `remove(colony, person, generation, cause)`:

1. **Record.** One `accounts.db` transaction deletes the member's row if its generation is still the one given, writes
   `removals(colony_id, person_id, generation, cause, source, request_id, recorded_at, settled_at)`, cancels the
   person's pending pairings and sign-ins for the colony, and enqueues the `MembershipChanged` record. From this
   commit the accounts service refuses every JWT of that colony naming the person, whatever its own revocation state.
2. **Answer** the notice. The answer waits for the commit and for nothing after it.
3. **Revoke** at the signer with the `request_id` and generation. The signer commits locally, then publishes on the
   three existing paths: the account JWT through the operator (closes NATS connections), `ants_devices` (anthub and
   other readers), and ants-server's revocation route (raises the authz epoch, sends `revoked` and ends SSE streams).
   Once the operator has acknowledged the push, and not before, it deletes the person's records in `ants_humans`.
4. **Settle.** `settled_at` is set once the signer reports the three paths and the deletes. Until then the row is
   retried after 1 s, doubling to 60 s, without a limit and across restarts, with the same `request_id`. A row
   unsettled after 5 min shows as `revocation pending` to the colony's owners and in the host's doctor.

**What the person leaves behind.** Daemons check the signatures on an assistant grant, a pre-allow rule and a
confirmation, not whether the key that signed was revoked since, so revoking keys does not end them. The signer
therefore deletes `<human>.assistant`, `<human>.preallow`, `<human>.confirmed` and the person's entry `<human>`, as
`ants auth revoke HUMAN` does. Once the entry is gone, daemons take the person for no human, and what goes to the owner
of their threads goes to the default human. The hosted signer deletes all four records and retires each affected
assistant's identity and shared settings. An identity with a live credential again is left alone, including when a
rejoined person or another owner uses the same name.

**The deletes wait for the push.** Until the hub has the new account JWT, the person's devices are connected and may
write these four keys. A delete that ran first could be undone by a device, with nothing left to repeat it. If the push
fails, no delete runs, and the retry does both in that order. A failed identity delete also retries without deleting
an identity that has a live credential again. The self-hosted signer keeps the same order.

**A rejoin waits for the removal to settle.** The deletes name the person, not a generation, so a late one could take a
rejoined person's new records. `accept` therefore answers `503` while `removals` holds an unsettled row of that person
in that colony, read in its own transaction, and leaves the invitation unused. The signer runs one `revoke` at a time
for each colony and person, so a call that timed out has ended before a later one settles the row. The self-hosted
signer holds the approval of a withdrawn name in the same way.

The self-hosted signer runs the same steps on its own files: the withdrawal and `revoked.json` are the record,
`offboarded.jsonl` gains the causes `notice` and `check`, and an unacknowledged push or delete is retried from
them at start.

A removal is colony-scoped by construction: `remove` takes one colony, and an enterprise configuration knows only its
own. The person's handle, personal colony, other teams and host-wide links are untouched. An issuer's deletion of an
account is this removal and never `POST /internal/v1/persons/{person_id}/revoke`.

**A sole owner removed by the enterprise** loses access at once like anyone else. Who owns the colony then is Open
Question 10; until quang answers, the colony keeps running without an owner and the host's operator is told. The page
warns when a colony with an active issuer has a single owner who is linked to it.

### Notices from the provider

A provider announces removals over SCIM 2.0 (RFC 7644), the one push Entra and Okta both offer a custom application.
The accounts service, or a self-hosted signer at `public_url`, serves it at `/v1/enterprise/{config_id}/scim/v2/`.

- **Authentication.** A 256-bit bearer made for one configuration, shown once and stored as its SHA-256. Two are valid
  while the owner rotates them. An unknown token and an unknown `config_id` are the same `401`. Entra's own token, sent
  when its secret field is left blank, is refused: its audience is shared by every custom application.
- **What is a removal.** `active` set to false by `PATCH`, `PUT` or `POST`, or a `DELETE`, of an account whose
  `externalId` equals a member's `directory_id`. It goes to `remove` with the generation read in the same transaction.
  - Okta sends `active: false` only, by `PUT` from a custom app and by `PATCH` from a catalog one, and never `DELETE`.
    Entra sends `PATCH` when a person is unassigned, blocked or deleted, and `DELETE` when the deletion becomes final.
  - Accepted forms: `op` in any case, a `path` of `active` or an object without a path, and `"False"` as a string. A
    `PUT` without `active` leaves it as it was.
  - A blocked or suspended account is therefore a removal too. The person returns by a new invitation.
- **Answers.** `2xx` only after `remove` has committed. If it cannot commit, `429` with `Retry-After`: Entra repeats any
  failed operation in later cycles, but Okta documents automatic retries for `429` alone. A repeated `active: false`
  finds the account inactive and answers the same `2xx`. A repeated `DELETE` is `404`, as SCIM has it.
- **What a notice cannot do.** `active: true`, a `POST` and a changed `externalId` or `userName` touch only the
  provider's own record of the account. They add, restore and rename no member.
- **What is stored.** `enterprise_accounts(config_id, scim_id, external_id, user_name, active, deleted_at, updated_at)`,
  because a provider looks an account up (`filter=userName eq …`, `externalId eq …`, `GET /Users/{id}`) before it
  changes it. A `DELETE` keeps the row as deleted, answers `404` for it from then on, and still counts as inactive when
  someone joins, until the provider creates the account anew. Other attributes are dropped unread. None of it is
  published. Answers hold only what the provider sent.
- **Also served:** `/ServiceProviderConfig`, `/ResourceTypes`, `/Schemas`, and `/Groups` as an empty list, which Entra's
  connection test reads. Writes to groups are `501`. Bodies are at most 64 KiB, and each configuration is rate-limited.
- **Setup traps.** An older Okta organization may not offer SCIM on an OIDC application. A second, provisioning-only
  application with the same assignments then sends the notices. Entra maps `mailNickname` to `externalId` by default,
  which matches nobody. The page and docs ask for `objectId`, and the issuer page counts the linked members for whom the
  provider has sent no account.

**Not notices.** OIDC back-channel logout asks to end sessions, not a membership, so it is not offered. Shared Signals
(CAEP, RISC) could be a second sender into the same `remove` later.

**Missed notices.** Entra sends in cycles, slows to one a day while its calls fail and stops after four weeks. Okta
leaves a failed call for an administrator to retry. Google Workspace pushes only to applications in its catalog, and
Keycloak pushes nothing without an extension. A self-hosted signer may have no address a provider reaches. "At once"
therefore counts from receipt, and the periodic check covers the rest.

### Periodic reconciliation

Every `sweep`, with jitter, the accounts service (or the self-hosted signer) asks the directory about each member linked
to the active configuration. It uses the colony's own read-only credential, never a person's token:
docs/spec/accounts.md keeps none, and a refused refresh token also follows a password change or an idle period, so it
proves no departure. Sign-in, renewal and requests never wait for this loop.

An adapter answers `Present`, `Gone` or `Unknown` for one `directory_id`:

| `directory.kind` | Reads | `Gone` | Credential |
| --- | --- | --- | --- |
| `entra` | Microsoft Graph `GET /users/{oid}` with `accountEnabled`, and membership of `directory.group` if one is named | `404`, disabled, or not in the group | Client secret with `User.Read.All`, plus `GroupMember.Read.All` for a group |
| `okta` | `GET /api/v1/apps/{app}/users/{sub}` | `404` | Service app with `okta.apps.read`. Okta takes no secret here, so ants makes the key and shows its public half |
| `google` | Directory API `GET /users/{sub}` | `404`, `suspended` or `archived` | Service account with `admin.directory.user.readonly`, acting as an administrator the enterprise names |
| `scim` | `GET /Users/{sub}` of a directory that serves SCIM, such as Keycloak 26.8 | `404` or `active: false` | OAuth client credentials |

- **Is the directory answering?** Each round first lists one account and reads it back by id, with the same credential.
  Both go through the same application or group as the members' reads, so a deleted group fails them. If either fails,
  or the list is empty, the whole round is `Unknown`. This catches a wrong tenant, a deleted application and a lost
  permission, which can also look like `404`. It depends on no named person, who might leave.
- **Outage.** A timeout, `5xx`, `429`, `401`, `403`, a refused credential, or an answer that does not parse is
  `Unknown`. `Unknown` changes nothing, however long it lasts. The loop backs off up to `sweep`.
- **Confirmed loss.** `Gone` twice, at least 60 s apart, with the directory check passing before each read. The
  generation is the one read before the first. A notice needs no confirmation.
- **Seen by** the colony's owners and doctor: the last complete round, and a warning once a day has passed without one,
  with the reason (such as an expired secret). The last notice received is shown beside it.
- **Joining** by an ordinary invitation reads the directory once, then the provider's own record in the transaction that
  adds the member. `Gone`, or an account last sent as inactive or deleted, is `403 EnterpriseInactive`. `Unknown` is
  `503`: a join can wait, unlike a renewal.
- **Required.** A configuration becomes active only with an adapter that works, so no colony relies on notices alone.
  An issuer whose directory none of these reads cannot be used yet (Open Question 14).

A missed removal is found within `sweep`, plus 60 s and the length of a round. Entra without a `group` finds disabled
and deleted accounts, not a person merely unassigned from the application; the page says so.

The vendor behaviour in these two sections comes from the vendors' documentation, read on 2026-12-22. Okta's `404` for
an unassigned person and Google's for a deleted one are not documented there. `ants-292.25` proves each adapter on a
real tenant before offering it.

### Races

| Order of events | Result |
| --- | --- |
| Renewal commits, then removal | The new key has the same generation and is revoked with the old one. |
| Removal commits, then renewal | Refused: the key is revoked and its generation is at the fence. |
| Membership checked, removal, then a delayed `sign-human` | Refused at the fence. The accounts service answers `403 NotMember`. |
| Removal recorded, signer down | The accounts service refuses the person at once. The signer's directory view refuses renewal once it reads `MembershipChanged`. The row is retried until the keys are revoked. |
| Signer committed, a propagation path down | Issuance and renewal are refused. `revoke` answers `502` and is retried until all three paths and the deletes in `ants_humans` acknowledge. |
| Push down, the person's device still connected and writing its records in `ants_humans` | No delete runs until the push is acknowledged and the device is cut off. The deletes then take whatever it wrote. |
| Notice and check find the same removal | The second finds no member of that generation and changes nothing. |
| Person rejoins while the old removal is still retried | `accept` is `503` until the removal has settled, so no retry of it runs after the rejoin. |
| Check started before a rejoin answers `Gone` after it | The generation differs, so it is dropped and the new membership is checked in the next round. |
| Owner replaces the issuer or directory during a check or sign-in | The `config_id` or `directory_revision` differs, so the result is dropped. |
| `accounts.db` restored from a backup older than a removal | The signer refuses a generation at or below the fence or below the highest it has issued to the person, and returns both numbers. The accounts service raises `member_generations.last` to the greater. A row that this very `accept` created is a new join: it takes the next generation and is signed again. A row from the backup takes the highest issued generation if that is above the fence, as the person had rejoined, and is otherwise recorded as the missing removal. |
| `signer.db` restored from a backup older than a removal | The signer's answers carry a counter that rises with each fence. When it is lower than the last one the accounts service saw, that service sends every row of `removals` again. The table is kept while the colony exists. A row already settled is sent with `records_deleted`: it raises the fence and revokes the keys at or below it, but deletes nothing in `ants_humans`. Its records were gone before it settled, and any there now are of a later membership. |
| Notice between the directory read and the commit of `accept` | `accept` reads the provider's record of the account in its own transaction. Inactive or deleted is `403 EnterpriseInactive`. If `accept` commits first, the notice finds the member and removes it. |
| An admin terminal enrolls another while its person is removed | One order revokes the new key with the rest, as it has the same generation. The other finds the admin key revoked. |

### Tests

Both modes run against a stub issuer with a directory and a notice sender, started twice for two issuers
(`--test-mode` gains `provider: "enterprise"`, `POST /__test/enterprise-removal` and an outage switch).

- **Sign-in:** wrong issuer, audience, nonce or `config_id`; a callback for another colony; the same `sub` from two
  issuers; the same email without a link; a multi-tenant issuer; a discovery document naming a private address, and
  one whose name resolves to a private address only on the second lookup.
- **Authority:** a member, a colony-only owner device and another colony's owner fail to change the issuer. No
  response or log holds a secret.
- **Colony-only:** an issuer that signs a member's `sub` at will gets that colony and nothing else: no `GET /v1/devices`
  of other colonies, no enrollment in the personal colony, no unlinking, deletion or export, the same after a renewal
  and through a device it paired or an admin terminal it enrolled, and one that terminal enrolled in turn.
- **Removal:** a notice, a duplicate, and a missed notice found by the check, each with a NATS connection, an ants SSE
  stream and an anthub stream open. All end. Requests, reconnects, renewal and sign-in are refused.
- **What is left behind,** on both signers: the person's assistant, connected at the time, is cut off and refused on
  reconnect and renewal. A decision of it held for a confirmation, and one a pre-allow rule covered, take no effect. A
  thread of the person's escalates to the default human. With the push failing and a device of the
  person still connected and rewriting all four records, nothing is deleted; once the push succeeds, all four go and
  stay gone. `accept` is refused until then. A person who rejoins has none of the old records, and keeps the new ones
  when a restored `signer.db` is sent every removal again.
- **Notices:** recorded Okta and Entra requests in each accepted form; a wrong, withdrawn and other configuration's
  token; `active: true` and `POST` for a removed member restore nothing; a commit that fails answers `429`, and the
  repeat removes.
- **Check:** each adapter's `Gone`; one `Gone` followed by `Present`; an empty directory, a wrong tenant and a lost
  permission remove nobody; the first account listed leaves and the check goes on. A mistyped group, a deleted group
  and a changed `directory_claim` remove nobody, and the first shows its list before activation.
- **Joining:** a former employee is refused by an ordinary invitation, joins by an outsider's and survives a check and a
  repeated notice. A current member who accepts an outsider's invitation keeps the link and is still removed by both.
- **Two colonies:** Ada is in her personal colony, team A (issuer X) and team B (first with issuer Y, then with X
  too). Removal in A leaves her devices, streams and renewals in the other two working throughout. B's
  notice credential cannot name anyone in A.
- **Races:** each row of the table above, with the process stopped between every two steps of `remove` and restarted.
- **Outage:** issuer, directory, or both down for longer than a credential's lifetime. Renewals succeed, nobody is
  removed, the state shows as unknown. A removal recorded before the outage stays in force through it, a restart and
  the recovery.

---

## Wire contract and published records in `ants-proto`

### Accounts service NATS account topology

`ants host accounts` owns a dedicated `(accounts-bus, accounts-store)` NATS account pair on the shared hub, using the
exact same `token_req: true` private store exports (`crates/ants-operator/src/auth/store.rs`) as a colony account pair, exported
specifically for the directory buckets and stream below. External services connect only to `accounts-bus` and never
directly to JetStream on `accounts-store`.

### New `ants_proto::accounts` module (no I/O, `wasm32`-clean)

1. **Core identifiers, JWT tags, and unified credentials response:**
   - `PersonId(Uuid)` — UUIDv7 formatted as canonical lowercase 36-char hyphenated string (safe as NATS subject token
     and KV key).
   - `PERSON_TAG: &str = "ants-person:"` — carried in every hosted human's NATS user JWT tags (`ants-person:<uuid>`).
     Add `PersonTag::tag(&PersonId)`, `PersonTag::from_tags(...)`, and `VerifiedUser::person_id(&self) -> Option<PersonId>`
     in `crates/ants-proto/src/roles.rs`.
   - `ACCOUNTS_ONLY_TAG: &str = "ants-accounts-only"` — carried on short-lived (15 m) person-only JWTs signed by
     `accounts-bus` (with zero NATS pub/sub permissions) for a person who currently has zero active hosted colonies.
   - `ColonyKind`: `Personal | Team`.
   - `ColonyRole`: `Owner | Member`.
   - `ColonyState`: `Active | Deleted | Departed`.
   - `DepartureReason`: `Deleted | Departed`.
   - `ColonyCredentials` (shared between `ants-web` and `ants login` via `ants_client::accounts`):
     ```rust
     pub struct ColonyCredentials {
         /// Immutable colony bus account public key (`A...`).
         pub colony: String,
         /// Display name (handle or team colony name).
         pub name: String,
         pub kind: ColonyKind,
         pub role: ColonyRole,
         /// Hub URL (`wss://...` for web devices, `tls://` or `wss://` for terminals).
         pub hub_url: String,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pub js_domain: Option<String>,
         pub user_jwt: String,
         pub expires_at: DateTime<Utc>,
     }
     ```
2. **Signed record envelope (pinned `U…` Ed25519 key, shared entity-counter monotonic `seq`, zero PII):**
   ```rust
   pub const ACCOUNTS_RECORD_VERSION: u32 = 1;
   pub const ACCOUNTS_RECORD_CONTEXT: &str = "ants-accounts-record-v1";

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   pub struct SignedRecord<T> {
       pub version: u32,
       /// Accounts service record-signing public user NKey (`U...`, KeyPairType::User),
       /// never an account (`A...`) or operator (`O...`) key.
       pub signer: String,
       /// Strictly monotonic per entity counter (`colony:<A>`, `person:<id>`, or
       /// `service:<service_id>:<A>`), starting at 1. Shared between KV records and stream
       /// events of the same change; never restarts, including across record-signing key rotation.
       pub seq: u64,
       pub issued_at: DateTime<Utc>,
       pub payload: T,
       /// Base64url-nopad Ed25519 signature over `ACCOUNTS_RECORD_CONTEXT + "\n" + canonical_json(...)`.
       pub signature: String,
   }
   ```
   - Readers call `SignedRecord::<T>::verify_slice(bytes, pinned_keys)` on the received JSON. Verification precedes
     typed decoding so equivalent timestamp spellings and omitted versus null fields remain distinct. Reserve
     `SignedRecord::verify` for locally constructed records. Both methods check `version == 1`,
     that `signer` is a valid `KeyPairType::User` (`U…`) present in `pinned_keys`, and the Ed25519 signature over
     `"ants-accounts-record-v1\n"` + `ants_proto::canonical_json` (`crates/ants-proto/src/admin.rs:622`) of
     the complete envelope excluding only the top-level `signature`. Accepting a slice of pinned `U…` keys supports zero-downtime key
     rotation (add new `U…` to readers -> switch writer -> remove old `U…`).
   - **Shared entity-counter monotonic `seq` rule:** `seq` is drawn from **three entity counters** (stored in
     `record_seqs`, keyed by counter — not separately by KV key and stream subject):
     - **One per colony `<A>` (`colony:<A>`):** shared by `ants_directory_colonies/<A>`,
       `ants_directory_members/<A>`, and `ants.accounts.colony.<A>`.
     - **One per person (`person:<person_id>`):** shared by `ants_directory_handles/<handle>` and
       `ants.accounts.person.<person_id>`.
     - **One per `(service_id, <A>)` (`service:<service_id>:<A>`):** shared by
       `ants_directory_creds/<service_id>.<A>` and `ants.accounts.service.<service_id>.<A>`.

     Each mutation increments its entity counter once and stamps that **same `seq`** on its KV write(s) and on its
     stream event(s). Counters **never restart**, including across a record-signing key rotation.
     Readers compare signed `seq` per destination across KV and events. Keep separate high-water marks for colony
     state by bus key, membership by bus key, handle by person id and credentials by service and bus key. Apply
     only a strictly newer value for that destination. For example, `MembershipChanged` and `ColonyMembership`
     update the same membership row. Neither advances the state row used by `ColonyCreated` and `ColonyEntry`.
     Replace the entire membership and keep its mark even when empty. A terminal colony or deleted person
     stays terminal regardless of sequence.
   - **Zero PII invariant:** No payload struct carries an email address, provider name, provider `sub`, OAuth token, or
     private key. Enforced by `insta` wire snapshot tests in `crates/ants-proto/tests/`.
3. **Published KV buckets and event stream:**

   | Kind | Name | Key / Subject | Payload (`SignedRecord<T>`) |
   | --- | --- | --- | --- |
   | KV | `ants_directory_handles` | `<handle>` | `HandleEntry { handle: String, person_id: PersonId, state: HandleState }` (`Active \| Deleted`) |
   | KV | `ants_directory_members` | `<bus_A…>` | `ColonyMembership { colony: String, name: String, kind: ColonyKind, members: Vec<ColonyMember> }` where `ColonyMember { person_id: PersonId, name: UserId, role: ColonyRole }` |
   | KV | `ants_directory_colonies` | `<bus_A…>` | `ColonyEntry { colony: String, name: String, kind: ColonyKind, state: ColonyState }` |
   | KV | `ants_directory_creds` | `<service_id>.<bus_A…>` | `ServiceCreds { service_id: String, colony: String, name: String, user_key: String, jwt: String, permissions_version: PermissionsVersion, expires_at: DateTime<Utc> }` |
   | Stream | `ANTS_ACCOUNTS` | `ants.accounts.colony.<bus_A…>` | `ColonyEvent`: `ColonyCreated { colony, name, kind }` \| `ColonyDeleted { colony, name, reason: DepartureReason }` \| `MembershipChanged { colony, name, members }` |
   | Stream | `ANTS_ACCOUNTS` | `ants.accounts.person.<person_id>` | `PersonEvent`: `PersonDeleted { person_id, handle }` |
   | Stream | `ANTS_ACCOUNTS` | `ants.accounts.service.<service_id>.<bus_A…>` | `ServiceEvent`: `ServiceCredsIssued(ServiceCreds)` |

   - **Gone colonies and handles stay in KV forever:** `ants_directory_colonies` keeps `Deleted` and `Departed` entries
     and **never deletes the key**; `ants_directory_handles` keeps `Deleted` entries and **never deletes the key**
     (and `ants_directory_members` writes `members: []` on deletion/departure). A reader offline longer than
     `ANTS_ACCOUNTS`'s 7-day retention resyncs from KV alone and always sees an explicit terminal state rather than an
     ambiguous missing key.
   - Keeping materialized current state in KV buckets **plus** ordered lifecycle events in `ANTS_ACCOUNTS` lets readers
     cold-start or recover after outages via KV direct-gets while reacting instantly in strict stream order via a single
     durable pull consumer, keeping their last verified snapshot on disk whenever the host is unreachable
     (`docs/spec/accounts.md#what-the-host-publishes`).
4. **Read-only `directory-reader` NATS role (`Permissions::for_directory_reader(service_id: &str)`):**
   Issued on `accounts-bus` (separate from colony accounts) with `service_id` validated as a single lowercase token.
   Uses **one durable pull consumer `dir-<service_id>`** on `ANTS_ACCOUNTS` with NATS multi-subject `filter_subjects =
   ["ants.accounts.colony.>", "ants.accounts.person.>", "ants.accounts.service.<service_id>.>"]` (supported by the
   hub's required `nats-server >= 2.15.3`, `bus/connect.rs:21-31`), preserving strict global stream order
   (`ColonyCreated` before `ServiceCredsIssued`, `MembershipChanged` before `PersonDeleted`) with a single cursor
   (`host_position`):
   - `publish` (JetStream API requests only — zero data-write subjects):
     - For each of `ants_directory_handles`, `ants_directory_members`, `ants_directory_colonies`:
       `$JS.API.STREAM.INFO.<kv>`, `$JS.API.DIRECT.GET.<kv>`, `$JS.API.DIRECT.GET.<kv>.>`, and
       `ordered_consumer_subjects(&kv)`.
     - For `ants_directory_creds` (strictly scoped to `<service_id>`):
       `$JS.API.STREAM.INFO.KV_ants_directory_creds`,
       `$JS.API.DIRECT.GET.KV_ants_directory_creds.$KV.ants_directory_creds.<service_id>.>`, and scoped consumer
       `CREATE`/`INFO`/`DELETE`/`MSG.NEXT` on `dir-<service_id>-creds` filtering `$KV.ants_directory_creds.<service_id>.>`.
     - For `ANTS_ACCOUNTS` (single durable `dir-<service_id>`):
       `$JS.API.STREAM.INFO.ANTS_ACCOUNTS`,
       `$JS.API.CONSUMER.CREATE.ANTS_ACCOUNTS.dir-<service_id>`,
       `$JS.API.CONSUMER.INFO.ANTS_ACCOUNTS.dir-<service_id>`,
       `$JS.API.CONSUMER.DELETE.ANTS_ACCOUNTS.dir-<service_id>`,
       `$JS.API.CONSUMER.MSG.NEXT.ANTS_ACCOUNTS.dir-<service_id>`,
       `$JS.ACK.*.*.ANTS_ACCOUNTS.dir-<service_id>.>`, and
       `$JS.FC.*.*.ANTS_ACCOUNTS.>`.
   - `subscribe`: `["_INBOX.dir.<service_id>.>"]`.
   - Zero `$KV.>`, zero `ants.accounts.>`, zero `STREAM.CREATE/UPDATE/DELETE/PURGE`.
   - *Security note on `CONSUMER.CREATE.ANTS_ACCOUNTS.dir-<service_id>`:* NATS does not ACL-check JSON `filter_subjects`
     at consumer creation, so another service with `for_directory_reader` could theoretically request `ANTS_ACCOUNTS`
     events for another `service_id`. That leaks **zero secrets and zero PII**: `ServiceCredsIssued` carries only a
     public user JWT bound to `sub = U_<service_id>`, unusable without that service's private seed `SU_<service_id>`.
     `ants_directory_creds` KV remains strictly subject-scoped to `$KV.ants_directory_creds.<service_id>.>`.
5. **How anthub (`hub-k53`, anthub PR #104 `docs/design/sharing.md`) consumes the contract:**
   - anthub connects to `accounts-bus` using its `directory-reader` credentials (`service_id = "anthub"`), pinning the
     accounts service's `U…` record-signing public key(s) in `anthub.toml`, and reads its single durable consumer
     `dir-anthub` with `filter_subjects = ["ants.accounts.colony.>", "ants.accounts.person.>",
     "ants.accounts.service.anthub.>"]`, tracking one stream `host_position` and per-destination marks
     (`colony:<A>`, `members:<A>`, `handle:<person_id>`, `creds:<A>` for this service).
   - On `ColonyCreated` followed by `ServiceCredsIssued`, anthub verifies `SignedRecord`, validates `ServiceCreds.jwt`
     against `colony` (`AB…`) and its own local `U_anthub` seed (no private key traveled), activates the account with no
     operator step, and opens that colony's bus connection. On subsequent `ServiceCredsIssued` (15d refresh,
     `PERMISSIONS_VERSION`/role change, or key rotation), anthub swaps the creds file and reconnects.
   - On `ColonyDeleted { reason: Deleted | Departed }`, anthub treats both identically: stops serving the account as
     host-sourced and lapses all sharing invitations to/from it.
   - On repo invitation creation: anthub resolves the invitee's handle via `ants_directory_handles` (`handle ->
     person_id`).
   - On invitation acceptance: the invitee authenticates with credentials from their own hosted colony (`iss == AB…`);
     anthub verifies the JWT against `AB…`, extracts `person_id` from `VerifiedUser::person_id()`, and checks its cached
     host-signed `ColonyMembership` for `AB…` to confirm `(person_id, jwt.name)` is an active member. On
     `MembershipChanged` removing the person or `PersonDeleted`, anthub ends the grant in the same transaction.
6. **Canonical reserved-names list (`ants_proto::accounts::reserved`):**
   Compiled into `ants-proto` as the **sole** canonical reserved-names list shared by `ants host accounts`,
   `ants-client` (`wasm32`), `ants-web` (which asserts in CI that every top-level static route segment is present), and
   `anthub` (which honors the list from `ants-proto` and may enforce its own local check as well; there is no
   host-only config extension that the page or `anthub` would not see). **Ownership & updates:** whenever `ants-web` or
   `anthub` introduces a new top-level path segment, that team files a task on board `ants` to add it to
   `ants_proto::accounts::reserved` and ships it in the next `ants-proto` release:
   - **ants bus-reserved names:** `system-messenger`, `system-sage`, `messenger`, `sage`, `channel-manager`, `signer`,
     `keeper`, `revoked`, `bootstrap`.
   - **ants-web top-level routes & static assets:** `auth`, `login`, `logout`, `pair`, `invite`, `invites`, `welcome`,
     `new`, `settings`, `account`, `accounts`, `colonies`, `colony`, `devices`, `providers`, `assets`, `static`,
     `site.json`, `version.json`, `csp`, `shell.html`, `_`, `.well-known`, `well-known`.
   - **anthub & generic reserved slugs:** `api`, `releases`, `anthub`, `health`, `healthz`, `metrics`, `git`, `ssh`,
     `webhooks`, `admin`, `org`, `orgs`, `repo`, `repos`, `user`, `users`, `explore`, `search`, `help`, `docs`,
     `status`, `raw`, `blobs`, `issues`, `pulls`.
   - **shared-origin routes, new claims only (`CLAIM_RESERVED_NAMES`):** anthub's marketing routes `features`,
     `pricing`, `enterprise`, `security` and `blog` (quang, 2026-12-17, ants-ngx), and `v1`, the root of the Ants API
     ([service-split.md](service-split.md#the-shared-hosted-origin), ants-j1l). Handle, colony and team creation checks
     them with `validate_claim`; a path serving an existing owner (credential issuance and renewal, anthub's owner
     refresh) checks only `validate_name`, so an owner already holding one keeps it, and repository names stay free of
     them. An owner named `v1` would be unreachable on the shared origin, so anthub checks for one before that origin
     opens (hub-7in).

---

## HTTP API, `ants-web` contract, `ants_client::accounts`, and `ants login` pairing

This section settles all cross-team contract questions from `ants-web` (`web-idv`, impa's architecture outline and
navi's flows) and specifies `ants-k4m` and `ants-9lt`. It follows the page's half as reviewed on quang/ants-web#44 at
`a00eb610` (`web-idv.1.3`, `ants-292.14`): one return path, typed callback errors, the three `DELETE`s and their
preconditions, the invitation and pairing answers, `LastOwner`'s colonies, the Apple file, recovery by `signin`, and a
`U_new` proof for every request that binds a new key.

### Settled cross-team contract decisions (`ants-web` / `web-idv`)

1. **Colonies on the wire are always `bus_pub` (`A…`), never names:**
   - Every path parameter `{colony}`, every `fresh:delete-colony:<bus_pub>` purpose, and every JSON `colony` field uses
     the colony's immutable **`bus_pub` (`A…`)**. Colony `name` is used strictly for creation
     (`POST /v1/colonies { name }`), display, and web routes (`/:colony`).
   - Every endpoint that mints colony device credentials returns the unified `ColonyCredentials` struct (`{ colony,
     name, kind, role, hub_url, js_domain?, user_jwt, expires_at }`).
2. **Provider callbacks on the shared origin (`ants-9lt`, `docs/spec/accounts.md#outside-setup`):**
   - Provider redirect URIs live on the **shared origin**: `https://<shared-origin>/auth/<provider>/callback`
     (`provider ∈ {google, apple, github}`), registered once per provider.
   - The Cloudflare Worker transparently forwards `GET` and `POST` (`application/x-www-form-urlencoded` for Apple
     `form_post`) on `/auth/<provider>/callback` to `ants host accounts`, storing and logging nothing, and returns the
     accounts service's `303 See Other` redirect to `https://<shared-origin>/auth/done#code=<redeem_code>` (or
     `/auth/error#reason=<typed_code>`). Putting the one-time code in the URL fragment ensures it never appears in
     server logs, proxies, or `Referer` headers. The Worker passes only a `303` whose `Location` is `/auth/done#…` or
     `/auth/error#…` on the shared origin and turns anything else into a `502` (`ants-web`
     `docs/design/accounts-page.md`, "Forwarding the providers' returns", quang/ants-web#44 at `a00eb610`).
   - **The return path is always `/auth/done`:** `GET /v1/auth/start` takes `return_path=/auth/done` and refuses any
     other value with `400`; the page keeps where to go next in its own `sessionStorage`, so the service holds no
     page routes and no open redirect is possible.
   - **Callback errors are typed (`ants_client::accounts::AuthCallbackError`):** a callback that yields no redeem code
     redirects to `/auth/error#reason=<code>`, where `<code>` is one of:

     | `reason` | `AuthCallbackError` | When |
     | --- | --- | --- |
     | `expired_state` | `ExpiredState` | The `auth_states` row is past its 10-minute TTL or already consumed. |
     | `invalid_state` | `InvalidState` | The `state` is missing, malformed or fails its HMAC, or the callback lacks its parameters. |
     | `cancelled` | `Cancelled` | The person cancelled or denied consent at the provider. |
     | `provider_error` | `ProviderError` | Any other provider error, a failed code exchange or JWKS fetch, or an ID token or GitHub `/user` answer that fails verification. |
     | `rate_limited` | `RateLimited` | A callback or provider rate limit was hit. |

     `AuthCallbackError::parse` maps any other `reason` to `Unknown(String)`, which the service never emits, so the
     service can add a reason before the page knows it. A reason carries no detail from the provider, which stays in
     the service's log.
   - **The Apple file is served by `ants host accounts` and forwarded by the Worker:**
     `GET /.well-known/apple-developer-domain-association.txt` answers `200 text/plain` with the file configured for
     the Apple provider in `accounts.toml`, or `404` when none is configured. The Worker forwards the path from the
     shared origin like the callbacks, so Apple's registration stays in `accounts.toml` with the rest of the Apple
     provider (`web-idv.2`).
   - `ants host accounts` serves its JSON API on its own origin (`https://accounts.<domain>`, listed in the host page's
     CSP per `docs/spec/clients.md#the-web-client`) with strict CORS:
     - `Access-Control-Allow-Origin: https://<shared-origin>` (exact match only; never `*`)
     - `Vary: Origin`
     - No `Access-Control-Allow-Credentials`
     - `Access-Control-Allow-Methods: GET, POST, PUT, DELETE`
     - `Access-Control-Allow-Headers: Authorization, Content-Type, X-Ants-Timestamp, X-Ants-Nonce, X-Ants-Signature`
     - `Access-Control-Expose-Headers: Retry-After` (for `429 RateLimited`)
     - `Access-Control-Max-Age: 600`
   - The shared NATS hub's `websocket.allowed_origins` lists `["https://<shared-origin>"]` exactly (unchanged when new
     colonies sign up; audited by `ants doctor`).
3. **Stateless per-request authentication after sign-in & clock-skew recovery:**
   - Every authenticated request carries:
     - `Authorization: Ants-Device <user_jwt>`
     - `X-Ants-Timestamp: <RFC3339 UTC>` (accepted within ±120 s of server clock)
     - `X-Ants-Nonce: <UUIDv4>` (rejected on replay within the 240 s window)
     - `X-Ants-Signature: <base64url-nopad Ed25519 signature by jwt.sub>`
   - Canonical signed bytes (domain-separated, fixed by test vectors in `ants_client::accounts`):
     ```text
     ants-accounts-req-v1
     <UPPERCASE_METHOD>
     <PATH_AND_QUERY>
     <LOWERCASE_HEX_SHA256_OF_RAW_BODY>
     <X-Ants-Timestamp>
     <X-Ants-Nonce>
     ```
   - **Clock skew (`ClockSkew`):** If `|X-Ants-Timestamp - server_now| > 120s`, `ants host accounts` responds with HTTP
     `401` JSON `{ "error": "clock_skew", "server_time": "<RFC3339 UTC>" }` (parsed as `AccountsErrorKind::ClockSkew {
     server_time }`), letting cross-origin browsers compute a local offset and retry once without needing
     `Access-Control-Expose-Headers: Date`.
   - **Which JWT names the person (including zero-active-colonies):**
     - Normally, **any** unrevoked, unexpired hosted-colony human device JWT carrying `ants-person:<person_id>`
       (personal or team colony) authenticates person-level calls; colony-scoped calls additionally verify `person_id`
       holds the required role (`owner` or `member`) in the target `bus_pub`, regardless of which colony issued the
       authenticating JWT. Two exceptions: a colony-only JWT authenticates calls on its own colony alone (`403
       ColonyOnly` elsewhere), and a JWT of a colony the person is no longer a member of authenticates nothing (`401`).
     - **Zero active hosted colonies** (e.g., personal colony taken out or deleted, and zero team colonies): `redeem`
       for `signin` mints a short-lived (**15-minute**, never renewed — expiry triggers a new sign-in),
       person-only JWT signed by `accounts-bus` (`iss = accounts_bus_pub`, `sub = device_pub`, `name = handle`, tags
       `[ants-person:<person_id>, ants-web, ants-accounts-only]`, **zero NATS publish/subscribe permissions** so it can
       never connect to any colony) and returns `{ status: "no_colonies", person_id, handle, accounts_jwt, expires_at }`.
       `ants host accounts` accepts this `ants-accounts-only` JWT for all person-level endpoints (`GET /v1/me`,
       `POST /v1/colonies`, `POST /v1/invites/{token}/accept`, `DELETE /v1/providers/{p}`, `DELETE /v1/me`,
       `GET /v1/devices`, `POST /v1/auth/redeem`). Once the person creates a team colony or accepts an invitation, they
       receive a normal `ColonyCredentials` JWT for that colony.
4. **Which colony a `signin` redeem issues credentials for & cross-colony browser enrollment:**
   - `GET /v1/auth/start` accepts an optional `colony=<bus_pub>` query parameter (bound into signed `state`). On
     `signin` redeem, `ants host accounts` issues `ColonyCredentials` for:
     1. the requested `colony` (if specified and the person is an active member of it; `403 NotMember` otherwise), else
     2. the person's active personal colony (if still hosted), else
     3. the person's earliest-joined active team colony, else
     4. `{ status: "no_colonies", person_id, handle, accounts_jwt, expires_at }` as above.
   - **Enrolling a signed-in browser in another of the person's colonies without a new identity check:** **Allowed.**
     Because a web device is never an admin (`WEB_TAG`), a browser already holding a valid JWT for any colony of
     `person_id` generates a fresh non-exportable WebCrypto Ed25519 keypair `U_new` for target colony `{colony}`
     (`bus_pub`) and calls `POST /v1/colonies/{colony}/devices/web` carrying `{ public_key: U_new, label?,
     proof_signature }` in the JSON body (where `proof_signature` is by `U_new` over
     `"ants-web-enroll-v1\n{colony}\n{U_new}\n{timestamp}\n{nonce}"`, authenticated with the standard device-signed
     headers of the existing JWT). Returns `ColonyCredentials`.
5. **Authentication and identity-binding rules per `/v1/auth/redeem` purpose:**
   - **`signin`:** Page generates a **new** WebCrypto keypair `U_new` for the target colony;
     `POST /v1/auth/redeem` requires only `device_key` (`U_new`) PoP (plus optional `label`, default `"Web browser"`).
     Recovery on a new browser is this same `signin` with a linked provider, which finds the existing person
     (`docs/spec/accounts.md#devices-and-terminals`); there is no separate `recover` purpose.
   - **`link` and `fresh:*`:** `device_key` MUST be the page's **existing** device key (`jwt.sub`), and
     `POST /v1/auth/redeem` MUST carry **both** the standard device-signed request headers
     (`Authorization: Ants-Device <jwt>`, `X-Ants-Timestamp`, `X-Ants-Nonce`, `X-Ants-Signature`) **and** the
     `device_key` redeem PoP (made by that same key):
     - **`fresh:*`:** The verified link `(issuer, subject)` MUST resolve to the **exact same `person_id`** as
       the authenticating JWT; otherwise return `403 IdentityMismatch`. Must satisfy `now - checked_at <= 300s`;
       executes the bound action atomically. For `fresh:pair:` the action only records freshness.
     - **`link`:** If `(issuer, subject)` is already linked to a **different** `person_id`, return
       `409 ProviderAlreadyLinked`. If already linked to the caller's `person_id`, succeed idempotently.
   - **`invite:<token>`:**
     - If already signed in: page calls `POST /v1/invites/{token}/accept` directly (device-signed + `U_new` PoP for the
       team colony) — no IdP round-trip required; returns `ColonyCredentials`.
     - If not signed in yet: page runs `GET /v1/auth/start?purpose=invite:<token>&device_key=<U_new>&...`. On redeem
       (PoP by `U_new`), an **existing** `person_id` joins the team colony and receives `ColonyCredentials` for that
       team colony (keyed to `U_new`); a **new** person receives `{ status: "needs_handle", signup_token, invite_token }`
       and `POST /v1/auth/signup` creates the personal colony (issuing `personal: ColonyCredentials` for `U_new`) and
       records membership in the invited team colony (`joined_colony: { colony, name, kind, role }`), after which the
       page enrolls a distinct WebCrypto key in `joined_colony` via `POST /v1/colonies/{colony}/devices/web` — preserving
       one-key-per-colony cleanly.
6. **Device granularity & labels:**
   - **One device per `(colony, DeviceId / public_key)`**, matching `ants`'s existing `DeviceId` and per-colony renewal
     key rotation (`crates/ants-client/src/device.rs`). `GET /v1/devices` returns all live devices of `person_id` across
     all colonies: `{ colony, name, device_id, public_key, kind: "web"|"terminal", admin, label, created_at,
     expires_at }`.
   - **Web device `label`:** Optional `label?: String` accepted from the page on `POST /v1/auth/redeem`,
     `POST /v1/auth/signup`, and `POST /v1/colonies/{colony}/devices/web` (validated via `devices::check_label`,
     defaulting to `"Web browser"` when omitted).
7. **Admin pairing flow, pairing code format, lifetime, and lockouts:**
   - **Code format & alphabet:** 8 characters from unambiguous 32-char uppercase alphabet
     `ABCDEFGHJKLMNPQRSTUVWXYZ23456789` (no `0/O/1/I/L`; 40 bits entropy), displayed as `XXXX-XXXX` and normalized
     (strip spaces/hyphens, uppercase) on lookup.
   - **Lifetime & lockouts:** `PAIRING_TTL = 10m` (600 s), single-use. **5 failed/denied attempts against a pairing
     code lock that code (`state = 'locked'`)**, and **per-IP + per-`person_id` rate limiting (10 lookups/min)** caps
     unknown-code guesses so an attacker cannot brute-force active codes across users.
   - **First admin.** Pair a non-admin terminal first. Where colony policy authorizes the owner to grant admin,
     that terminal can start a separate grant for a new terminal. Ownership alone never tags the signing device.
   - **Non-admin pairing.** The approver checks the fingerprint, label and colony. A signed
     `POST /v1/pair/{pair_id}/approve` with `{ colony, admin: false }` issues a non-admin credential after
     checking membership. The page offers only this grant. Reject web or accounts-only callers asking for
     `admin: true` with 403, even after a passkey check. Never issue admin to a web key.
   - **Admin pairing (ants-f5w).** `requested_admin` expresses intent only. An authorized non-web approver
     explicitly selects admin for this terminal. The signed request binds the colony, immutable target keys,
     pair id, approver person and device, and grant. Freeze these on the pending row and return
     `202 { status: "needs_fresh_check", purpose: "fresh:pair:<pair_id>" }`. Reject conflicting changes.
   - **Page handoff.** After the 202 the approving terminal tells the human to reopen or refresh `/pair`
     with the same user code. The page signs a new lookup with its existing device key. For a live pending
     grant, only the person in `pending_by_person_id` receives `pending_check: { purpose: "fresh:pair:<pair_id>",
     bus_pub: <pending_colony_bus_pub> }`. A different person gets `403 IdentityMismatch` without details.
     An expired pairing returns `410 Expired`. A live request without a pending grant returns
     `pending_check: null`. For an admin request in that state, direct the human to the approving terminal
     and offer a refresh. Never derive a check from `requested_admin` or `colony_hint`, or automatically
     submit a non-admin approval. Reject even an explicit non-admin approval racing a frozen grant
     with `409 Conflict`.
   - **Freshness only.** Show the target fingerprint and frozen colony. On confirmation use the returned
     purpose for a linked provider or passkey with the existing page key. Both paths require a live pending
     decision at start and redeem. Reject a missing decision with `409 Conflict`, expiry with `410 Expired`
     and a different person at redeem with `403 IdentityMismatch`. Atomically match the purpose and person,
     consume the redeem code and store the authentication time as `fresh_checked_at`. Return
     `200 { "status": "fresh_recorded" }`. The page directs the human back to the original approving
     terminal. It never reports approval or issuance here. The target still polls as `pending`.
   - **Final approval.** The original terminal repeats the decision with a new
     signature and nonce. Recheck its authority and the entire binding, expiry and freshness (at most 300 s),
     consume the grant once and have the signer issue the credential. No NATS or first-device exemption.
     Test web initiation and completion refusals, mismatched person, expired proof, target substitution and replay.
8. **Invitation preview before sign-in:** `GET /v1/invites/{token}` (unauthenticated, rate-limited) returns non-PII
   preview metadata `{ colony, name, inviter_handle, expires_at, status: "valid"|"expired"|"revoked"|"used" }` (and
   opaque `404` for unknown tokens).
9. **Destructive actions, personal colony deletion, and sole-owner handling:**
   - **Fresh check gates:** Admin pairing (`fresh:pair:<pair_id>`) is required by `docs/spec/accounts.md`. Fresh checks
     (`<= 5m`, purpose-bound) for key export (`fresh:export:<export_id>`), colony deletion
     (`fresh:delete-colony:<bus_pub>`), person deletion (`fresh:delete-person`), and provider unlinking
     (`fresh:unlink-provider:<provider>`) are designed in and **marked pending `quang`'s confirmation** (requested by
     `riju`; dropping the fresh-check gate on any of them is a one-line policy toggle that leaves the rest of the API
     unchanged). Unlinking the last remaining provider or passkey is always refused (`409 LastProvider`).
   - **Preconditions before the fresh check:** `DELETE /v1/colonies/{colony}`, `DELETE /v1/me` and
     `DELETE /v1/providers/{provider}` are device-signed and check their preconditions first: `403 NotMember` or
     `403 NotOwner` (colony not owned by the caller), `404 NotFound` (unknown, deleted or departed colony, or provider
     not linked), `409 Conflict` (a colony concerned is `exporting` or already `deleting`), `409 LastOwner` (the caller
     is the sole owner of an active team colony) and `409 LastProvider` end the request before any trip to the
     provider. Only then does an action that needs a fresh check answer
     `202 { "status": "needs_fresh_check", "purpose": "<fresh:…>" }`, as admin pairing does; an action that needs none
     completes with `200` (`{ "status": "deleted", "colony": "<bus_pub>" }`, `{ "status": "deleted" }` or
     `{ "status": "unlinked", "provider": "<provider>" }`). Deleting a colony mints no replacement credential: a
     browser left without a colony JWT signs in again and gets the `accounts_jwt`. Redeeming the fresh check checks
     the same preconditions again inside the transaction that executes the bound action, and refuses with the same
     error and details if they changed meanwhile; the page never sends the `DELETE` again.
   - **`LastOwner` names the colonies:** `409 { "error": "last_owner", "colonies": [{ "colony": "<bus_pub>", "name":
     "<name>" }] }`, parsed as `AccountsErrorKind::LastOwner { colonies: Vec<ColonyRef> }` with
     `ColonyRef { colony: String, name: String }`: every team colony whose sole owner the caller is, so the page can
     show where another owner is needed.
   - **Standard device signature (no fresh check):** revoking a single device, creating/revoking invite links, removing
     another member from a team colony (owner check), leaving a team colony.
   - **Deleting a personal colony on its own:** Following `docs/spec/accounts.md` as written ("Deleting a colony. Its
     owner deletes it"), `DELETE /v1/colonies/{colony}` (or `fresh:delete-colony:<bus_pub>`) deletes **any** colony
     owned by the caller — personal or team. Deleting a personal colony keeps the person's `person_id`, handle,
     provider links, and team memberships intact; if zero hosted colonies remain, the person authenticates via the
     `ants-accounts-only` JWT above (see Open Question 9 for `quang`'s pending ruling on personal-colony deletion and
     recreation).
   - **Sole owner of a team colony (pending `quang`, Open Question 10):** `docs/spec/accounts.md` does not yet settle
     what happens when the sole owner of a team colony tries to leave, delete their person, or triggers a mandatory
     Apple `account-delete` notice (`riju` has put options to `quang`, recommending `409 LastOwner` on self-service
     leave/delete and auto-promoting the longest-standing remaining human on mandatory Apple `account-delete`, deleting
     the colony if no other human remains). `colony_members.joined_at` supports auto-promotion with zero schema change;
     this design holds any host-operator ownership transfer mechanism until `quang` decides.

### HTTP API summary (`ants host accounts`)

All `{colony}` path parameters are `bus_pub` (`A…`).

| Method & path | Auth | Purpose |
| --- | --- | --- |
| `GET /v1/auth/start?provider=&device_key=&purpose=&colony=&return_path=/auth/done` | Public (top-level nav; validates `device_key` is `U…`, optional `colony` is `A…`, `return_path` is exactly `/auth/done` — no open redirects) | Generates PKCE + signed `state` (`purpose ∈ {signin, link, invite:<token>, fresh:pair:<id>, fresh:export:<id>, fresh:delete-colony:<bus_pub>, fresh:delete-person, fresh:unlink-provider:<p>}`) and `302` redirects to provider |
| `GET\|POST /auth/<provider>/callback` *(shared origin, forwarded by Worker)* | Signed `state` | Exchanges code + PKCE, verifies ID token / GitHub `/user`, discards tokens, issues 120 s `redeem_code`, `303` redirects to `/auth/done#code=…`, or to `/auth/error#reason=<AuthCallbackError>` without a code |
| `POST /v1/auth/redeem` | `U_new` PoP (`signin`/`invite:`); existing `device_key` PoP + device-signed headers (`link`/`fresh:*`) | Redeems `redeem_code` once (body takes optional `label`); returns `ColonyCredentials` (or `{ status: "no_colonies", accounts_jwt, ... }`), `{ status: "needs_handle", signup_token, invite_token? }`, or executes bound `link`/`fresh:*` action atomically (`fresh:pair:<pair_id>` returns `200 { status: "fresh_recorded" }` for provider and passkey) |
| `POST /v1/auth/signup` | `U_new` PoP (`signup_token`, `handle`, optional `label`) | Validates handle + reserved list + namespace, provisions personal colony (and joins `invite_token` if present), returns `{ person_id, handle, personal: ColonyCredentials, joined_colony? }` |
| `GET /v1/me` | Device-signed (colony or `accounts_jwt`) | Returns `person_id`, `handle`, linked providers (names + linked timestamps only; no emails/subs), and colonies (`{ colony, name, kind, role }`) |
| `DELETE /v1/me` | Device-signed (colony or `accounts_jwt`) | Deletes the person after preconditions (`409 LastOwner { colonies }`, `409 Conflict` while an owned colony is exporting): `202 { status: "needs_fresh_check", purpose: "fresh:delete-person" }` when a fresh check is required, else `200` |
| `DELETE /v1/providers/{provider}` | Device-signed (colony or `accounts_jwt`) | Unlinks a provider after preconditions (`404 NotFound` if not linked, `409 LastProvider`): `202 { status: "needs_fresh_check", purpose: "fresh:unlink-provider:<provider>" }` when a fresh check is required, else `200` |
| `POST /v1/colonies` | Device-signed (colony or `accounts_jwt`) + `U_new` PoP | Creates a team colony `{ name, public_key, label?, proof_signature }` (checks reserved list, namespace, per-person cap), returns `ColonyCredentials` |
| `POST /v1/colonies/{colony}/devices/web` | Device-signed + `U_new` PoP in body | Enrolls this browser in another colony of `person_id` without a new IdP check; returns `ColonyCredentials` |
| `DELETE /v1/colonies/{colony}` | Device-signed (owner) | Deletes the colony after preconditions (`404 NotFound`, `403 NotMember`/`NotOwner`, `409 Conflict` while exporting or deleting): `202 { status: "needs_fresh_check", purpose: "fresh:delete-colony:<bus_pub>" }` when a fresh check is required, else `200` |
| `GET /v1/colonies/{colony}/members` | Device-signed (member) | Lists colony members `{ person_id, handle, role, joined_at }` |
| `PUT /v1/colonies/{colony}/members/{person_id}/role` | Device-signed (owner) | Promotes/demotes owner |
| `DELETE /v1/colonies/{colony}/members/{person_id}` | Device-signed (owner or self) | Removes human or leaves colony, revokes all their devices in that colony immediately, updates `ColonyMembership` |
| `POST /v1/colonies/{colony}/invites` | Device-signed (owner) | Creates expiring invite link (default 7d, single-use); returns `{ invite_id, token, expires_at, max_uses }`, the plaintext `token` only here (the page builds `https://<shared-origin>/invite#token=<token>`) |
| `GET /v1/colonies/{colony}/invites` / `DELETE .../{invite_id}` | Device-signed (owner) | Lists or withdraws pending invites |
| `GET /v1/invites/{token}` | Public (rate-limited) | Non-PII invite preview `{ colony, name, inviter_handle, expires_at, status }` |
| `POST /v1/invites/{token}/accept` | Device-signed (colony or `accounts_jwt`) + `U_new` PoP | Joins caller's `person_id` to the team colony, returns `ColonyCredentials` |
| `POST /v1/pair` | `terminal_pub` PoP (`ants-pair-v1`) | `ants login` starts pairing session -> `{ pair_id, user_code, verification_url, expires_at, poll_interval_secs }`, `verification_url` being `https://<public_origin>/pair#code=XXXX-XXXX` |
| `GET /v1/pair/{user_code}` | Device-signed | `/pair` looks up pairing details (`pair_id`, key fingerprint, label, `requested_admin`, `colony_hint`, `expires_at`, `pending_check` null or `{ purpose, bus_pub }` for the pending approver only). Mismatch 403, expiry 410 |
| `POST /v1/pair/{pair_id}/approve` | Device-signed | Body `{ colony: <bus_pub>, admin: bool }`: approves immediately when `admin == false` unless a grant is pending (409); rejects web admin grants (403), otherwise records a pending admin grant and returns `202 { status: "needs_fresh_check", purpose: "fresh:pair:<pair_id>" }` until the original non-web approver signs again after fresh authentication |
| `POST /v1/pair/{pair_id}/deny` | Device-signed | Denies pairing session |
| `POST /v1/pair/{pair_id}/poll` | `terminal_pub` PoP (`ants-pair-poll-v1`) | `ants login` polls until `pending \| expired \| denied \| approved { handle, credentials: ColonyCredentials }` |
| `GET /v1/devices` / `DELETE /v1/devices/{colony}/{public_key}` | Device-signed (colony or `accounts_jwt`) | Lists all of `person_id`'s devices across colonies / revokes one device immediately |
| `POST /v1/colonies/{colony}/export/begin` / `fetch` / `confirm` | Device-signed (owner) + `fresh:export:<id>` + `account.nk` proof on confirm | Two-phase X25519-sealed key takeout (see [Taking the keys out](#taking-the-keys-out-ants-colony-export-and-self-hosted-adoption)) |
| `POST /v1/webhooks/apple` | Apple JWKS-signed JWT | Handles `account-delete` and `consent-revoked` server-to-server notices |
| `GET /v1/colonies/by-name/{team}/sign-in` | Public, rate-limited | `{ enterprise: null \| { label } }`: whether the page offers the team's issuer. An unknown team answers as one without an issuer |
| `GET\|PUT\|DELETE /v1/colonies/{colony}/issuer` | Device-signed (owner, not colony-only); `PUT` and `DELETE` need `fresh:issuer:<bus_pub>` from a host-wide method | The colony's issuer configuration, its state (`draft`, `active`), last notice, last check and errors. Secrets are write-only |
| `POST /v1/colonies/{colony}/issuer/notice-token` | As `PUT` above | Makes a notice credential, shown once; the previous one stays valid until the owner withdraws it |
| `GET /auth/enterprise/{config_id}/callback` *(shared origin, forwarded by Worker)* | Signed `state` | As `/auth/<provider>/callback`, for the configuration `state` names |
| `/v1/enterprise/{config_id}/scim/v2/…` | The configuration's notice credential | Notices of removal ([Notices from the provider](#notices-from-the-provider)) |
| `POST /v1/auth/passkey/options` | Public, rate-limited (`signup`, `signin`, `invite:<token>`); device-signed (`link`, `fresh:*`) | Starts a WebAuthn ceremony bound to `device_key`: `{ state_id, options, expires_at }` ([Passkeys](#passkeys-webauthn-at-the-accounts-service)) |
| `POST /v1/auth/passkey/verify` | `state_id` | Verifies the ceremony once and returns `{ code }`, the redeem code `POST /v1/auth/redeem` takes |
| `DELETE /v1/passkeys/{credential_id}` | Device-signed (colony or `accounts_jwt`) | Removes a passkey after preconditions (`404 NotFound`, `409 LastProvider`): `202 { status: "needs_fresh_check", purpose: "fresh:unlink-passkey:<credential_id>" }` when a fresh check is required, else `200` |

### `ants_client::accounts` sans-IO client (`ants-k4m`)

Added as `crates/ants-client/src/accounts/` (no I/O, no runtime, `wasm32-unknown-unknown` clean, mirroring `ants-web`'s
`anthub` client pattern) and shipped in an `ants` release tag so `ants-web` and `ants login` share one wire
implementation:

- **Request builders & response parsers** for every endpoint in the table above (using `ColonyCredentials` and `bus_pub`
  everywhere), returning plain `HttpRequest { method, url, headers, body }` structs and parsing `(status, body)` into
  typed responses.
- **Canonical signing helpers:** `request_signing_bytes`, `redeem_signing_bytes`, `web_enroll_signing_bytes`,
  `signup_signing_bytes`, `colony_create_signing_bytes`, `invite_accept_signing_bytes`, `pair_signing_bytes`,
  `pair_poll_signing_bytes`, `export_confirm_signing_bytes` — pinned by deterministic test vectors. Each request that
  binds a new key `U_new` carries a proof by `U_new` over its own domain-separated bytes, so a proof made for one
  request never verifies for another:

  | Request | Helper | Bytes signed by `U_new` |
  | --- | --- | --- |
  | `POST /v1/auth/redeem` (`signin`, `invite:<token>`) | `redeem_signing_bytes` | `"ants-redeem-v1\n{redeem_code}\n{device_key}"` |
  | `POST /v1/auth/signup` | `signup_signing_bytes` | `"ants-signup-v1\n{signup_token}\n{handle}\n{U_new}"` (the token is single-use and bound to `U_new` at redeem, so no headers are needed) |
  | `POST /v1/colonies` | `colony_create_signing_bytes` | `"ants-colony-create-v1\n{name}\n{U_new}\n{timestamp}\n{nonce}"` |
  | `POST /v1/colonies/{colony}/devices/web` | `web_enroll_signing_bytes` | `"ants-web-enroll-v1\n{colony}\n{U_new}\n{timestamp}\n{nonce}"` |
  | `POST /v1/invites/{token}/accept` | `invite_accept_signing_bytes` | `"ants-invite-accept-v1\n{token}\n{U_new}\n{timestamp}\n{nonce}"` |

  `{timestamp}` and `{nonce}` are the request's `X-Ants-Timestamp` and `X-Ants-Nonce`, so the device-signed headers'
  replay window covers the proof too.

  All proofs use UTF-8, LF separators and no added final newline. The JSON field `proof_signature` holds
  base64url without padding. Redeem and signup carry `device_key`. Signup uses the same key as redeem.
  The terminal signs `ants-pair-v1\n{terminal_pub}\n{xkey}\n{label}\n{requested_admin}\n{colony_hint}`
  (lowercase boolean, empty last field for an omitted hint), then `ants-pair-poll-v1\n{pair_id}\n{terminal_pub}`
  for polling. Keep LF out of all fields. Export confirmation uses the account key as described below.

  The client returns origin-relative URLs. Resolve against the configured accounts origin without rewriting
  the path or body. For device calls, sign `HttpRequest::signing_bytes`, call `authorize` with the same timestamp
  and nonce and the raw signature, then pass status and response bytes to `parse`. For provider callbacks,
  pass the redirect status, trusted shared origin and Location to `parse_location`. The browser navigates to
  `start_url` directly. The transport handles retry timing, storage, key generation and signature creation.
- **Callback errors (`AuthCallbackError`):** `ExpiredState`, `InvalidState`, `Cancelled`, `ProviderError`,
  `RateLimited`, `Unknown(String)`, parsed from `/auth/error#reason=` (see settled decision 2).
- **Typed error enum (`AccountsErrorKind`):** `Reserved`, `Taken`, `InvalidName`, `Expired`, `Replayed`, `WrongKey`,
  `IdentityMismatch`, `ProviderAlreadyLinked`, `StaleCheck`, `ClockSkew { server_time: DateTime<Utc> }`, `RateLimited`,
  `NotOwner`, `NotMember`, `LastOwner { colonies: Vec<ColonyRef> }`, `LastProvider`, `QuotaExceeded`, `NotFound`,
  `Conflict`, `Unavailable`, and for passkeys `UnknownPasskey` and `PasskeyRejected`.
- **Reserved names & handle rule:** Re-exports `ants_proto::accounts::reserved` (`RESERVED_NAMES`, `is_reserved`,
  `validate_name`, and for new claims `CLAIM_RESERVED_NAMES`, `is_claim_reserved`, `validate_claim`) for `ants-web`'s
  `/:colony` route filter, sign-up and team forms, and CI check.

### `ants login` pairing over HTTPS

Clean pre-1.0 split in `crates/ants-operator/src/cmd/login.rs`:

- **Hosted pairing (default when `--hub` is omitted):**
  `ants login [--host URL] [--colony ALIAS] [--label TEXT] [--admin] [--store-key] [--use]` (`ANTS_HOST` fallback;
  once quang chooses the shared domain, it becomes the compiled default for `--host`). No `--name` (comes from the
  person's handle) and **no bootstrap credentials**.
- **Self-hosted registration (when `--hub URL` is passed):**
  `ants login --hub URL --name HUMAN [--provider github|google|apple] [--bootstrap FILE] [--auth-url URL] ...`
- **Hosted pairing flow:**
  1. Generate local `KeyPair::new_user()` (`U…`) and `XKey::new()` (`X…`) in memory (never written to disk until
     settled).
  2. Call `POST /v1/pair` over `crates/ants-operator/src/http.rs` (`hyper` + `tokio-rustls`) using `ants_client::accounts`,
     proving possession of `U…` and sending `xkey`, `label`, `requested_admin`, and optional `colony_hint`.
  3. **Anti-phishing check:** Verify `verification_url` is the trusted `--host` origin's `/pair#code=<user_code>` before
     displaying `XXXX-XXXX`, URL, and local expiry.
  4. Human opens `/pair#code=XXXX-XXXX` (or `/pair` and types the code), confirms key fingerprint, label, target
     colony and non-admin grant. For admin, show the fingerprint to the authorized approving terminal and use
     the fresh authentication and signed confirmation flow above. A page alone cannot complete that request.
  5. CLI polls `POST /v1/pair/{pair_id}/poll` (signed by `U…`, respecting `poll_interval_secs`, `429` backoff,
     `expires_at`, Ctrl-C).
  6. On `approved { handle, credentials: ColonyCredentials }`, verify `user_jwt` with `auth::verified` +
     `Finding::from_jwt`: `claims.iss == credentials.colony`, `claims.sub == key.public_key()`,
     `claims.name == handle`, `finding.kind == Kind::Human`, `!finding.web`, `finding.xkey == Some(xkey_pub)`,
     `finding.person_id == Some(...)`, and check whether `finding.admin` matches request (printing clearly if the
     approving human granted or withheld admin).
  7. Resolve local alias (defaults to `credentials.name`, overridden by `--colony`), run `check_account` so an existing
     profile for another bus account is never overwritten, write `~/.config/ants/colonies/<alias>/<handle>.creds` (or
     OS keystore with `--store-key`), and update `[colonies.<alias>]` in `~/.ants/config.toml` — extending
     `config::colonies::Section` (`crates/ants-daemon/src/config/colonies.rs:20-28`) with optional `host: Option<String>`
     so `ants colony export` and `ants doctor` recognize hosted profiles.

---

## Taking the keys out (`ants colony export`) and self-hosted adoption

Taking a hosted colony's account keys out must never lose the sole copy of `account.nk` if an HTTP response drops, must
never expose raw account seeds to a browser, and must cleanly remove the colony from the shared hub and shared anthub
(`docs/spec/accounts.md#taking-the-keys-out`).

### Two-phase X25519-sealed CLI export

Command: `ants colony export [--colony NAME] --out FILE [--passphrase-file FILE]` (in `crates/ants-operator/src/cmd/colony.rs`).

1. **Warning & begin (`POST /v1/colonies/{colony}/export/begin`):** Requires a hosted profile (`[colonies.<name>].host`)
   and owner device credentials. Before confirming, `ants colony export` **explicitly warns the owner** that taking the
   keys out moves the colony's identity and keys only — **stored threads, boards, teams, trails, and attachments stay
   behind on the host and the colony starts empty on its new hub**, and its shared anthub account and sharing
   invitations end. CLI generates an ephemeral `XKey` (`recipient_xkey`) in memory and begins an export session,
   receiving `{ export_id, user_code, verification_url, expires_at }`.
2. **Fresh owner confirmation on the page:** Owner confirms `user_code` on `/pair` (with fresh identity check
   `purpose = fresh:export:<export_id>`, pending `quang` on Open Question 11; keeps account seeds completely out of the
   browser and protects against a stolen terminal key evicting a colony).
3. **Fetch & local durable write (`POST /v1/colonies/{colony}/export/fetch`):** Accounts service marks colony
   `state = 'exporting'`, detaches `ants host keeper`, freezes mutations on `ants host signer`, and asks the signer to
   assemble `{ account.nk, store.nk, issued.jsonl, revoked.json }` and X25519-seal it to `recipient_xkey` (returning
   `{ sealed_bundle, confirm_challenge }`). CLI opens `sealed_bundle`, verifies both `A…` seeds match the colony's
   `bus_pub` and `store_pub`, writes a standard Format 2 `age`-encrypted `ants auth backup` archive
   (`crates/ants-operator/src/credentials/backup.rs:33-65`, directly readable by `ants auth restore`), and `fsync`s the file.
4. **Cryptographic confirm & host teardown (`POST /v1/colonies/{colony}/export/confirm`):** CLI signs
   `"ants-export-confirm-v1\n{export_id}\n{bus_pub}\n{confirm_challenge}"` **using the decrypted `account.nk` itself** —
   cryptographically proving the owner possesses the live account key on disk. Only upon verifying this signature does
   the host execute idempotent teardown:
   - `ants host operator` revokes `"*"`, awaits `$JS.API.ACCOUNT.PURGE.<store_A>`, and issues `$SYS.REQ.CLAIMS.DELETE`
     for `bus` and `store`.
   - `ants host signer` wipes all encrypted seeds, `issued`, and `revoked` rows for the colony.
   - `ants host accounts` marks `state = 'departed'` and publishes `ColonyEntry { state: Departed }`,
     `ColonyMembership { members: [] }`, and `ColonyDeleted { reason: Departed }` on `accounts-bus`, causing the shared
     anthub to drop the account and lapse its sharing invitations.
   *(If never confirmed before `expires_at`, the owner can re-fetch or cancel back to `active`; no keys are destroyed.)*

### Adopting onto a self-hosted hub (`ants auth init-operator`)

Today `auth::init` (`crates/ants-operator/src/auth.rs:132`) calls `refuse_keys_held`, refusing to generate an operator when
`account.nk` and `store.nk` already exist. Add **`ants auth init-operator [--dir DIR]`**: verifies `holds_colony(dir)`
and `!holds_operator(dir)`, generates `operator.nk` + `system.nk`, and writes `server.conf` wrapping the preserved
`(account.nk, store.nk)` with `revoked.json` applied.

Full self-hosted migration sequence:
`ants colony export --out colony.age` -> `ants auth restore colony.age --dir DIR` -> `ants auth init-operator --dir DIR`
-> start self-hosted `nats-server` -> `ants init` -> `ants auth keeper` + `ants auth channel-manager` -> start
`ants signer`, `ants keeper`, `ants channel serve`, `ants daemon` -> update `[colonies.<name>]` `nats` URL (removing
`host`). All existing member and ant credentials continue working under the preserved `AB…` key. **A hosted colony
taken out starts empty on its new hub** (threads, boards, teams, trails, and attachments are not migrated, because the
host operates the store account and the owner holds no store-account credentials; exporting stored JetStream state is
out of scope without a separate product decision from `quang`).

---

## Self-hosted `ants signer` registration with Google, Apple, and GitHub

Replaces GitHub-device-flow-only registration (`crates/ants-daemon/src/config/registration.rs`,
`crates/ants-operator/src/signing/binding.rs`, `crates/ants-operator/src/credentials/issued.rs:100`) with the shared multi-provider
verifier:

### Generalized identity binding

Replace `Issued::github: Option<GithubAccount>` with:
```rust
pub enum IdentityProvider { Google, Apple, Github }

pub struct ExternalIdentity {
    /// The configured provider that checked; not part of the binding's key.
    pub provider: IdentityProvider,
    /// The binding's key, as for the accounts service's `provider_links`: an OIDC `sub` within its issuer, or a
    /// GitHub OAuth numeric user id (issuer `github`). Never email.
    pub link: oidc::Link,
    /// Optional human-readable hint for logs/approval prompts (e.g., GitHub login); never used for matching.
    pub display: Option<String>,
}
```
`signing/binding.rs` binds a colony `UserId` to the link's `(issuer, subject)` for good: no other external identity
can claim that name, and the same `(issuer, subject)` registering again adds a device.

### Config schema (`[registration]` in signer config)

```toml
[registration]
public_url = "https://signer.acme.example"  # required for Apple and web-callback Google/GitHub
listen = "127.0.0.1:8443"                   # optional minimal HTTP listener behind TLS reverse proxy
ttl = "30d"
web_ttl = "7d"
sweep = "6h"
email_domains = ["acme.example"]            # self-hosted auto-grant (pending Open Question 6)

[registration.google]
client_id = "..."
client_secret_file = "~/.config/ants/google-secret"  # or client_secret_store
hosted_domains = ["acme.example"]                    # optional Google Workspace `hd` auto-grant (pending OQ 6)

[registration.apple]
client_id = "net.acme.ants.signin"          # Apple Services ID
team_id = "..."
key_id = "..."
private_key_file = "~/.config/ants/apple-key.p8"     # or private_key_store

[registration.github]
client_id = "Ov23li..."
client_secret_file = "~/.config/ants/github-secret"  # optional when using device flow only
orgs = ["acme"]
teams = ["acme/core"]
token_file = "~/.config/ants/github-token"           # or token_store
```

### Apple HTTPS return URL and `ants login` in self-hosted colonies

Apple has no device flow and rejects `http://localhost` redirect URIs (`docs/spec/accounts.md#self-hosted-colonies`):

- When `[registration.apple]` is configured, `ants signer` requires `public_url` (`https://…` on an Apple-verified
  domain). Either `ants signer` serves `listen` behind a TLS proxy at `public_url`, or the colony's self-hosted
  `ants-web` origin forwards `/auth/<provider>/callback` and `/v1/pair*` to `ants signer`'s listener (exact same
  Worker-forwarding model as the host).
- `ants login --hub URL --name HUMAN --provider github` keeps the existing NATS bootstrap device flow when no
  `public_url` is set (and can also use the HTTPS flow when `--auth-url` is given).
- `ants login --hub URL --name HUMAN --provider apple` (or `google` with web callback) reuses the **same HTTPS pairing
  protocol** (`POST /v1/pair` -> browser signs in at `public_url` -> `POST /v1/pair/{id}/poll`) against `--auth-url`
  (or `public_url` advertised in the colony's `site.json`), avoiding a second pairing implementation.
- **Local issuance.** Keep `ants auth user NAME --human`. Provider-free `ants login` needs an existing human
  member to approve each new device. Bind the decision to the requested name, keys and colony. Membership alone
  never authorizes an admin grant.
- **Local admin approval.** The signer derives the approver from the verified non-web device credential.
  It binds a single-use challenge to the colony, approver's local human identity and device key, registration
  id, target name and keys, explicit admin grant and expiry. The approver reauthenticates from that terminal.
  Verify a fresh response to this challenge against a local authentication credential already bound to that
  human. A normal device signature, an unlocked keyring or a client's claim of a recent OS login cannot
  establish freshness. The original device signs the decision including the challenge and response.
  The signer checks both proofs against the same pending decision, rechecks authority and consumes it once
  before issuance. Reject missing, expired, replayed or mismatched proof. The local verification mechanism
  remains a design choice and must work remotely without a provider.
  Test A approving remotely alone with the signer unattended. If B authenticates for A's pending decision,
  refuse even when B operates the signer or holds admin. B can start a separate decision if authorized.
  Test changed target keys and revocation of A between challenge and confirmation.
- **Renewals (ants-292.18).** Check the live local grant and revocation state at issuance. Move GitHub membership
  checks to the sweep. Self-hosted GitHub org/team grants renew from the signer's records and keep the 6 h sweep;
  Google, Apple, and human-approved grants renew via standing approval over NATS without calling the provider.
  Ordinary renewal requires no provider round trip; email-domain grants require re-signing in.

---

## Surface summary

| Surface | Changes |
| --- | --- |
| **CLI** | `ants login` default hosted HTTPS pairing (`--host`, `--colony`, `--label`, `--admin`, `--store-key`, `--use`) without bootstrap creds; self-hosted provider-free member approval or `--provider github\|google\|apple` + `--auth-url`; `ants colony export` (two-phase X25519-sealed takeout with empty-start warning); `ants auth init-operator`; `ants auth keeper` + `ants auth leaf --keeper`; `ants keeper`; `ants host operator\|signer\|keeper\|accounts` (behind Cargo feature `host`, including `--test-mode` for `ants-404`); optional `host` field on `[colonies.<name>]`. `ants auth` and `ants signer` remain for self-hosted colonies; `ants login --provider oidc`, `ants auth issuer [--activate]` and `ants auth notice-token` for a self-hosted enterprise issuer. |
| **`ants chat`** | Nothing new: already opens and switches `[colonies.<name>]` profiles written by `ants login` (`7e6c4023`). |
| **Web client (`ants-web`)** | Owned by `ants-web` (`web-idv`). `ants` provides the shared-origin `/auth/<provider>/callback` contract, stateless device-signed HTTP API (`ants host accounts`, `bus_pub` everywhere, `ColonyCredentials`, `accounts_jwt` for zero-colony users, `ClockSkew`), exact shared-origin CORS and hub `allowed_origins` (`ants-9lt`), sans-IO `wasm32` client + canonical reserved names in `ants_client::accounts` (`ants-k4m`), and loopback `--test-mode` with stub providers & clock control (`ants-404`); passkeys: `POST /v1/auth/passkey/options` and `verify` passing WebAuthn's standard JSON through, `DELETE /v1/passkeys/{credential_id}`, `Me::passkeys`, with sign-up, conditional-UI sign-in, adding and removing passkeys on the page owned by `ants-web`; enterprise issuer: the owner's settings page, the sign-in button of a team that has one, linking while accepting an invitation, and each member's link state (`web-2x5.8`, `web-idv.14`). |
| **MCP tools** | None: signing up, pairing, and human membership are human-only (`docs/spec/accounts.md#where-it-shows`). |
| **Admin orders** | None: hosted human membership goes through the accounts service (`docs/spec/accounts.md#where-it-shows`). |
| **`ants doctor`** | (1) Hosted credentials (`doctor/credentials.rs`): when `[colonies.<name>].host` is set, suggest `ants renew` / `ants login` instead of `ants auth user` on an account-key machine; (2) Shared-hub checks (`doctor/server.rs`): clean skip text for hosted colonies without local keys (`account streams/consumers/limits` already landed in `00860103`); (3) Hub `allowed_origins` check on host config (`ants-9lt`); (4) New `"keeper key isolation"` `Status::Warn` check when `ants keeper`'s OS user can read `account.nk` or `store.nk` (`ants-qg9.9`), plus updating `doctor/{services,tasks,teams,ants,colony}.rs` from `ants signer` to `ants keeper`; (5) host `[passkeys] rp_id` matches `public_origin` and is no IP address; (6) `enterprise issuer`: discovery, client, directory credential, age of the last completed check, whether notices ever arrived, and removals not yet settled. |
| **Services / units** | Colony-side `Service::Keeper` (`contrib/systemd/ants-keeper.service`, `ants-keeper@.service`, `contrib/launchd/ants.keeper.plist`, `scripts/install-units.sh --keeper`, `ants setup` integration); host-side hardened Linux system units in `contrib/systemd/host/`. |
| **Docs** | Update `docs/auth.md` (Hosted colonies section, multi-provider self-hosted `[registration]`, `ants keeper` split), `docs/cli.md` (all new commands/flags, enforced by CLI doc tests), `docs/operations.md` (host services & offline root key runbook; `[passkeys]`, `rp_id` permanent once passkeys exist), and `docs/tasks.md` / `docs/trails.md` (`ants signer` -> `ants keeper`). |
| **`contrib/skills/`** | Nothing new: no ant signs anyone up (`docs/spec/accounts.md#where-it-shows`). |

---

## Outside setup and secrets inventory

What the host operator registers outside `ants` (`docs/spec/accounts.md#outside-setup`) and where every secret lives:

| Provider / Key | Registration / Generation | Public material | Secret & exact owner |
| --- | --- | --- | --- |
| **Google** | OAuth 2.0 Web Client for `https://<shared-origin>`, redirect URI `https://<shared-origin>/auth/google/callback` | `client_id` | `client_secret` -> `ants-accounts` only (`0400` / `LoadCredential`) |
| **Apple** | Apple Developer Program, App ID (Sign in with Apple), Services ID with verified domain `<shared-origin>` (`/.well-known/apple-developer-domain-association.txt`, configured in `accounts.toml`, served by `ants host accounts` and forwarded by the Worker), return URL `https://<shared-origin>/auth/apple/callback`, S2S notification URL `https://accounts.<domain>/v1/webhooks/apple` | `client_id` (Services ID), `team_id`, `key_id` | Sign in with Apple `.p8` private key -> `ants-accounts` only |
| **GitHub** | GitHub OAuth App for `https://<shared-origin>`, callback `https://<shared-origin>/auth/github/callback` | `client_id` | `client_secret` -> `ants-accounts` only |
| **Operator root key** | `ants host operator init-offline` | `operator.jwt` (in hub `nats-server.conf`) | `operator-root.nk` (`O…`) -> **offline cold storage only** |
| **Operator signing key** | `ants host operator init-offline` | Listed in `operator.jwt` `signing_keys` | `operator-signing.nk` (`O…`) + `$SYS` key -> `ants-operator` only |
| **Accounts record-signing key** | `ants host accounts init` | User NKey `U…` pinned by `anthub` and `ants host signer` | `accounts-signing.nk` (`SU…`) -> `ants-accounts` only |
| **Hosted signer KEK** | 32 random bytes (`ants host signer init`) | None (`kek_id` in DB) | `signer.kek` -> `ants-signer` only (separate backup from `signer.db`) |
| **Colonies' `(account.nk, store.nk)`** | Generated per colony by `ants host signer` | `bus_pub` (`A…`) published; `store_pub` internal | Envelope-encrypted in `signer.db` -> `ants-signer` only |

A team's enterprise registers its own client and gives the owner its id, secret and directory credential. They are kept
encrypted in `accounts.db` under `accounts.kek`, a KEK that only `ants-accounts` reads.

Self-hosted colonies enabling Google, Apple, or GitHub register their own clients with their colony's domain and keep
the provider secrets on their `ants signer` machine.

---

## Open questions for `quang`

All seven questions in [docs/spec/roadmap.md](../spec/roadmap.md), plus the three product questions `riju` escalated
during review of this design (9–11), operational defaults (8), the passkey library's license (12), and joining under an
enterprise issuer and its directories (13, 14). The table shows
what each blocks and the forward-compatible default this design prepares:

| # | Question | Sections blocked | Design default / forward-compatible preparation |
| --- | --- | --- | --- |
| 1 | **Handle renames** (`roadmap.md`): (a) never; (b) rename with old handle reserved/redirected; (c) rename freeing old handle at once. | Handle-rename API/UI and whether colony `UserId` decouples from handle. | Design defaults to immutable handles (a) while keying every internal table, HTTP path (`bus_pub`), JWT tag (`ants-person:<uuid>`), and directory record on immutable `PersonId` and `bus_pub`, so (b)/(c) remain cleanly addable later. |
| 2 | **Team colony roles** (`roadmap.md`): (a) multi-owner, any member may request `--admin`; (b) owners alone hold admin devices; (c) single owner only. | Final policy check on `PUT .../members/.../role` and `/pair` admin approval in team colonies. | Implements (a) with `ColonyRole::{Owner, Member}` stored in `colony_members` and published in `ColonyMembership`; switching to (b) or (c) is a single policy predicate. |
| 3 | **Invitation links** (`roadmap.md`): (a) single-use, 7-day expiry, withdrawable; (b) multi-use until expiry. | Invite creation flags and UI copy. | Schema stores `max_uses INTEGER` (default `1`) and `expires_at` (default `7d`), so (b) needs no schema migration. |
| 4 | **Deleting a colony or a person** (`roadmap.md`): (a) immediate; (b) 30-day soft delete with undo while stopped. | Final deletion saga path & undo endpoint. | Implements (a) with `state = 'suspended'` reserved in the `colonies`/`persons` state machine so (b) inserts a `suspended` hold (`revoke "*"` + detach keeper + `purge_after`) cleanly before `deleting`. |
| 5 | **A person with no provider left** (`roadmap.md`): (a) unrecoverable once all devices + providers are lost (signed-in device can link a new one); (b) host operator can manually bind a new provider. | Whether to add `ants host accounts bind-provider` operator CLI. | Passkeys count as sign-in methods. Refuses unlinking the last provider or passkey; existing signed-in devices can link a new provider or passkey via `purpose=link`. Operator CLI is an additive command if (b) is chosen. |
| 6 | **Self-hosted registration policy** (`roadmap.md`): (a) keep GitHub org/team + email domains (incl. Google Workspace `hd`); (b) keep GitHub grants, drop email domains; (c) human approval only. | Self-hosted auto-grant rules in `[registration]`. | Config schema models `[registration.github]` orgs/teams, `email_domains`, and `[registration.google] hosted_domains` cleanly; trimming for (b) or (c) removes fields cleanly before 1.0. |
| 7 | **The shared origin's domain** (`roadmap.md`). | Production deploy, default `--host` baked into `ants login`, and outside setup (Google/Apple/GitHub/CORS/`allowed_origins`). | All code takes `--host` / `public_origin` / `accounts_origin` from config and flags; the default constant drops in once decided. |
| 8 | **Hosted tier caps, leaf policy, & team-colony quota** *(operational, non-blocking for wire)*. | Production `operator.toml` / `accounts.toml` defaults (`personal` vs `team` caps, `leaf = 0` vs allowed, proposed `max_team_colonies = 5`). | Host-configurable operational defaults (not product-spec decisions). |
| 9 | **Deleting a personal colony on its own** *(escalated by `riju`)*: may a person delete their personal colony without deleting themselves, and if so can they create a new personal colony later? | Whether `DELETE /v1/colonies/{personal}` stays open and whether a recreate endpoint is needed. | Follows `docs/spec/accounts.md` as written (owner can delete any colony; `accounts_jwt` keeps the person functional with zero colonies). |
| 10 | **Sole owner of a team colony leaving / deleted** *(escalated by `riju`)*: refuse self-service leave & `DELETE /v1/me` with `LastOwner`? On mandatory Apple `account-delete`, auto-promote longest-standing remaining human (or delete if solo)? | Final policy in `DELETE .../members/...`, `DELETE /v1/me`, and `/v1/webhooks/apple`. | `colony_members.joined_at` is stored so auto-promotion needs zero schema change; holds any host-operator ownership transfer until decided. |
| 11 | **Fresh identity check on destructive actions** *(escalated by `riju`)*: require `<= 5m` fresh check before key export, deleting a colony, deleting the person, unlinking a provider or passkey, and adding one (`link`, which otherwise lets a stolen device key add a method that outlives its revocation) (mirroring admin pairing)? | Whether `fresh:export:*`, `fresh:delete-*`, `fresh:unlink-provider:*` are enforced or optional. | Included in the `purpose` enum and redeem flow; dropping the gate on any of them is a one-line policy change. |
| 12 | **MPL-2.0 for the WebAuthn library** *(`ants-292.16`, `ants-292.17`)*: allow a `deny.toml` license exception for `webauthn-rs`, `webauthn-rs-core`, `webauthn-rs-proto`, `webauthn-attestation-ca` and `crypto-glue` (MPL-2.0, used unmodified, host build only)? | Which crate the passkey build tasks use. | Designs on `webauthn-rs` 0.6; if refused, `webauthn_rp` (MIT OR Apache-2.0) behind the same module, with no change to the HTTP contract. |
| 13 | **Newcomers and outsiders under an enterprise issuer** *(for `riju` to check against the spec)*: (a) a person of the colony always admits: by an invitation on the host, which asks for an enterprise link unless the owner exempts an outsider, and by approval in a self-hosted colony; (b) the issuer's sign-in alone admits, for enterprises that assign the application to people at the provider. | Join flow, invitation fields, self-hosted registration policy. | (a) in both modes: docs/spec/accounts.md has humans join by invitation link, and docs/spec/colony.md signs at once only for listed GitHub organizations or teams or an email domain. (b) would be a policy on the configuration, with no change to links, generations or removal. |
| 14 | **Which directories the periodic check reads first**: Entra, Okta, Google Workspace and any directory serving SCIM (Keycloak). | Adapters in `ants-292.25`; which enterprises can use an issuer. | These four. An issuer with none of them cannot be activated, as notices alone leave a missed removal unfound. |

---

## Build plan (proposed task split)

Sized for independent PRs with unit and real-`nats-server` integration tests. Each task names its specialist area on
board `ants` (`wire`, `auth`, `tasks`, `cli`, `daemon`) and updates its own `docs/*.md` files. None of these tasks edit
`docs/spec/` (owned by `riju`). **Release cutover rule:** no `ants` release may be cut between Task 1 and Task 3; both
land under the single `PERMISSIONS_VERSION` `3 -> 4` bump, signed off by `quang`.

1. **Task 1 — Keeper permissions, `UserId::keeper()`, `Kind::Keeper`, and `PERMISSIONS_VERSION` 3 -> 4**
   *(area: `wire`, reviewed by `auth`)*
   - *Scope:* `crates/ants-proto/src/{ids.rs, keys.rs, reactions.rs, permissions.rs, permissions/services.rs}`,
     `crates/ants-daemon/src/{secrets/creds.rs, tasks/keeper.rs, tasks/keeper/forge.rs, daemon/incoming.rs,
     delivery/unserved.rs, mcp/messages.rs, mcp/routing.rs}`, `crates/ants-operator/src/{auth/issuing.rs, auth/renewal.rs,
     auth/uplink.rs, credentials/issued.rs, cmd/auth.rs}`.
   - *Depends on:* none.
   - *Acceptance:* `Permissions::for_keeper(hub_buckets)`, `UserId::keeper()`, `KEEPER_INBOX`, `keeper_serving_key()`,
     `ReactionsResponder::Keeper`, `ants auth keeper`, `ants auth leaf --keeper`, and `PERMISSIONS_VERSION = 4` land
     with full permission & wire tests; task-keeper events and forge wake notices use `UserId::keeper()`.

2. **Task 2 — Split `ants keeper` off `ants signer` (`ants-qg9.9`, un-deferred)** *(area: `tasks`)*
   - *Scope:* `crates/ants-operator/src/{cmd/keeper.rs, signing/signer.rs, signing/signer/ordered.rs, auth/short_lived.rs,
     service.rs, cmd/setup.rs, doctor/{services,tasks,teams,ants,colony,credentials}.rs, release/versions.rs}`,
     `contrib/systemd/ants-keeper.service`, `contrib/launchd/ants.keeper.plist`, `scripts/install-units.sh`,
     `docs/{auth,cli,operations,tasks,trails}.md`.
   - *Depends on:* Task 1.
   - *Acceptance:* `ants keeper` serves tasks, teams, trails, reactions, `--metrics`, and hub-only `keep_in_memory` with
     zero access to `account.nk`/`store.nk`; `ants signer` drops those keepers and `leave_team` uses short-lived
     team-directory creds; `ants doctor` emits `Status::Warn` on `"keeper key isolation"` when the keeper's OS user can
     read `account.nk` or `store.nk`; `ants setup`, units, and real-`nats-server` E2E tests pass.

3. **Task 3 — `ants-proto::accounts` directory records, `PersonId`/`ants-person:`, reserved names, and `for_directory_reader`**
   *(area: `wire`, batched with Task 1 under `PERMISSIONS_VERSION = 4`)*
   - *Scope:* `crates/ants-proto/src/{accounts.rs, accounts/*, roles.rs, permissions/services.rs}`,
     `crates/ants-operator/src/auth/store.rs`, `crates/ants-proto/tests/`.
   - *Depends on:* Task 1.
   - *Acceptance:* `PersonId`, `PersonTag` (`VerifiedUser::person_id()`), `ACCOUNTS_ONLY_TAG`, `ColonyCredentials`,
     `SignedRecord<T>` + `verify(pinned_u_keys)` with `KeyPairType::User` check and shared entity-counter monotonic `seq`, all
     KV/stream record types, `Permissions::for_directory_reader(service_id)` (single durable `dir-<service_id>` on
     `ANTS_ACCOUNTS` + scoped `ants_directory_creds`), and canonical `ants_proto::accounts::reserved` compile natively
     and for `wasm32-unknown-unknown`, with `insta` wire snapshots proving zero PII and real-`nats-server` (`>= 2.15.3`)
     tests verifying `filter_subjects` stream ordering and read-only enforcement.

4. **Task 4 — `ants_client::accounts` sans-IO client (`ants-k4m`, unblocks `ants-web` W4)** *(area: `wire`)*
   - *Scope:* `crates/ants-client/src/accounts/**`, `crates/ants-client/src/lib.rs`.
   - *Depends on:* Task 3.
   - *Acceptance:* Sans-IO, `wasm32`-clean request builders, response parsers (`bus_pub` everywhere, `ColonyCredentials`,
     `no_colonies` `accounts_jwt`), canonical signing-byte helpers with fixed test vectors (the device-signed
     headers and every `U_new` proof: redeem, signup, colony creation, web enrollment, invitation acceptance),
     `AccountsErrorKind` (including `ClockSkew { server_time }`, `IdentityMismatch`, `ProviderAlreadyLinked`,
     `LastOwner { colonies: Vec<ColonyRef> }`), `AuthCallbackError` for `/auth/error#reason=`, the start URL with
     `return_path=/auth/done`, and re-exported `reserved`
     names/validator for every `ants-web` and `ants login` flow; ready for the `quang`-approved `ants` release tag
     consumed by `ants-web` (`web-idv`).

5. **Task 5 — Operator-key service (`ants host operator`) and offline root initialization** *(area: `auth`)*
   - *Scope:* `Cargo.toml` (`host` feature, promote `rusqlite` & `zeroize` to workspace), `crates/ants-operator/src/{auth.rs,
     auth/claims.rs, credentials/push.rs}`, `crates/ants-server/src/host/operator/**`,
     `crates/ants-server/src/host/command.rs`, `docs/operations.md`, `docs/auth.md`.
   - *Depends on:* none (can run in parallel with Tasks 1–3; aligns with `ants-dgk`).
   - *Acceptance:* `ants host operator init-offline` generates offline root `operator.jwt` (`signing_keys` +
     `strict_signing_key_usage: true`) and `resolver: FULL` (`allow_delete: true`) config; `ants host operator` serves
     internal UDS (`SO_PEERCRED` / `getpeereid`) & mTLS account create (`store` before `bus`), update (`bus` before
     `store`), parameterized `ColonyLimits` (`max_bytes_required: false`), revocation push (`<= 8,000` / `<= 900 KiB`),
     and idempotent delete (`revoke "*"` -> awaited `$JS.API.ACCOUNT.PURGE.<store_A>` -> `$SYS.REQ.CLAIMS.DELETE` with
     verified signing-key behavior or documented zero-limit + `pending_root_delete` fallback), verified end-to-end
     against bundled `nats-server` (`>= 2.15.3`).

6. **Task 6 — Multi-tenant hosted colony signer (`ants host signer`) and encrypted SQLite key store** *(area: `auth`)*
   - *Scope:* `crates/ants-server/src/host/signer/**`.
   - *Depends on:* Tasks 1, 3, 5 *(does not depend on Task 2: hosted signer never embedded keepers)*.
   - *Acceptance:* Envelope encryption (`ring` HKDF + ChaCha20-Poly1305, AAD bound to `(kek_id, bus_pub, key_kind)`,
     `Zeroizing` per-call load/drop, `rotate-kek`), SQLite WAL `signer.db`, `directory-reader` cache for outage-resilient
     renewals (zero IdP calls, zero `signer -> accounts` RPC), idempotent colony create/bootstrap/sign-human (with
     `ants-person:`)/sign-service (`for_forge` 30d TTL)/revoke/drain/X25519-sealed export/delete RPCs, jittered
     per-colony reconnect backoff, and an **`N = 200` colony RSS & latency benchmark** on `current_thread` runtime.

7. **Task 7 — Multi-tenant hosted keeper pool (`ants host keeper`)** *(area: `tasks`)*
   - *Scope:* `crates/ants-server/src/host/keeper/**`, `crates/ants-daemon/src/tasks/keeper/**` (idle `View` eviction, jittered
     skip-when-clean `REPAIR`, forge-watch backoff).
   - *Depends on:* Tasks 2, 3.
   - *Acceptance:* Keyless multi-tenant pool runs per-colony `tasks`, `teams`, `trails`, `reactions`, `chanadm`, and
     `keep_in_memory` over isolated per-colony NATS clients using colony-signed JWTs, supports idempotent dynamic
     add/refresh/drop RPCs + consistent-hash sharding + jittered per-colony reconnect backoff, and passes an **`N = 200`
     colony RSS & idle-eviction benchmark** on `current_thread` runtime.

8. **Task 8 — Generic OIDC (Google/Apple) + GitHub provider verifier module** *(area: `auth`)*
   - *Scope:* `crates/ants-operator/src/oidc/**` (reusing `http.rs` + `ring::signature` RS256/ES256 + `EcdsaKeyPair`).
   - *Depends on:* none (can run in parallel with Tasks 1–5).
   - *Acceptance:* Authorization Code + PKCE (`S256`) + signed `state` + `nonce` + JWKS verification for Google and
     Apple (`form_post` + ES256 client secret + S2S `account-delete`/`consent-revoked` webhook verifier), plus GitHub
     OAuth Authorization Code + PKCE; zero token retention; comprehensive stub-HTTP unit tests.

9. **Task 9a — Accounts service core: SQLite schema, signed outbox publisher, lifecycle sagas & reconciler**
   *(area: `daemon`)*
   - *Scope:* `crates/ants-server/src/host/accounts/{db,outbox,saga,resign}.rs`.
   - *Depends on:* Tasks 3, 5, 6, 7.
   - *Acceptance:* Full SQLite WAL schema (`record_seqs`, `outbox` with `published_at` set only after JetStream ack,
     terminal `Deleted`/`Departed` KV retention), transactional signed `U…` record publishing to `accounts-bus`,
     idempotent provisioning/deletion/two-phase export sagas + crash startup reconciler, and periodic/event-driven
     `for_forge` + keeper credential re-signing; verified against real `nats-server`.

10. **Task 9b — Accounts service HTTP API, stateless request signing, CORS/origin checks (`ants-9lt`), and host units**
    *(area: `daemon`)*
    - *Scope:* `crates/ants-server/src/host/accounts/{http,auth,cors,apple_webhook}.rs`, `crates/ants-server/src/host/command.rs`,
      `crates/ants-operator/src/doctor/web.rs`, `contrib/systemd/host/*.service`, `docs/operations.md`.
    - *Depends on:* Tasks 4, 8, 9a.
    - *Acceptance:* All HTTP endpoints with `bus_pub` paths, `ColonyCredentials`, `ants-accounts-only` JWT for
      zero-colony users, two-step admin pairing binding + purpose-bound fresh checks (preconditions of the three
      `DELETE`s checked before `202 needs_fresh_check` and again at redeem), typed `/auth/error#reason=` callback
      errors, `return_path` refused unless `/auth/done`, `GET /.well-known/apple-developer-domain-association.txt`
      (`200 text/plain` or `404`), `ClockSkew { server_time }`,
      complete strict shared-origin CORS (`Vary: Origin`, `Access-Control-Allow-Methods`, `Retry-After`, `Max-Age`, no
      `*`, no credentials mode), `ants doctor` host `allowed_origins` check (`ants-9lt`), Apple S2S webhook, hardened
      Linux systemd units, and `scripts/check.sh --footprint` `< 10 MB` idle RSS for `ants daemon` with and without
      `--features host`.

11. **Task 9c — Accounts service loopback `--test-mode` with stub providers & clock control (`ants-404`)**
    *(area: `daemon`)*
    - *Scope:* `crates/ants-server/src/host/accounts/test_mode.rs`.
    - *Depends on:* Task 9b.
    - *Acceptance:* `ants host accounts --test-mode` serves stub Google/Apple (`form_post`)/GitHub providers with zero
      consent UI, deterministic identity selection via `POST /__test/next-identity` and `login_hint`,
      `POST /__test/apple-event`, and `POST /__test/clock`; strictly refuses startup on any non-loopback `listen`,
      non-loopback `public_origin`, or real provider secret. Full E2E test covers all `ants-404` scenarios.

12. **Task 10 — Hosted `ants login` HTTPS pairing, `ants colony export`, `ants auth init-operator`, and `ants doctor` hosted checks**
    *(area: `cli`)*
    - *Scope:* `crates/ants-daemon/src/config/colonies.rs` (`host` field), `crates/ants-operator/src/cmd/{login.rs, colony.rs,
      auth.rs}`, `crates/ants-operator/src/{auth.rs, doctor/credentials.rs, doctor/server.rs}`, `docs/{auth.md, cli.md}`.
    - *Depends on:* Tasks 4, 9c (CLI client work can begin after Task 4; full E2E runs against Task 9c `--test-mode`).
    - *Acceptance:* Hosted `ants login` pairs over HTTPS without bootstrap creds (non-admin + `--admin` with fresh check
      + anti-phishing origin check), writes `~/.config/ants/colonies/<alias>/<handle>.creds` and `[colonies.<alias>]`;
      `ants colony export` warns clearly that the colony starts empty on its new hub, completes two-phase X25519-sealed
      Format 2 `age` export + `account.nk`-signed confirm; `ants auth restore` + `ants auth init-operator` brings up an
      exported colony on a self-hosted `nats-server` with existing credentials still valid; `ants doctor` gives
      hosted-appropriate remediation and passes CLI doc tests.

13. **Task 11 — Self-hosted `ants signer` multi-provider registration (Google, Apple, GitHub)** *(area: `auth` + `cli`)*
    - *Scope:* `crates/ants-daemon/src/config/registration.rs`, `crates/ants-operator/src/{credentials/issued.rs,
      signing/binding.rs, signing/registrar/**, cmd/login.rs}`, `docs/auth.md`, `docs/cli.md`.
    - *Depends on:* Tasks 2 and 8 for generalized `ExternalIdentity` binding and GitHub/Google provider registration;
      depends on Task 10 only for reusing the HTTPS pairing flow in `ants login --hub ... --provider apple|google`.
    - *Acceptance:* `[registration.{google,apple,github}]` + `public_url`/`listen` config, generalized
      `ExternalIdentity` binding in `issued.jsonl`, Apple HTTPS callback + shared HTTPS pairing reuse for `ants login
      --hub ... --provider apple|google|github`, and integration tests covering all three providers on a self-hosted
      colony.

14. **Task 12 — Passkeys in the accounts service (`ants-292.16`)** *(area: `accounts`)*
    - *Scope:* `crates/ants-server/src/host/accounts/passkeys.rs` (the only module naming the WebAuthn crate), the `passkeys`
      and `passkey_ceremonies` tables and `persons.webauthn_user_id` in `db.rs`, redeem and signup binding in `http.rs`,
      the TTL sweep, `Cargo.toml` (`webauthn-rs` under feature `host`), `deny.toml` (after Open Question 12),
      `docs/operations.md` (`rp_id` permanent; what the per-IP and host-wide sign-up caps turn away).
    - *Depends on:* Tasks 9a and 9b, `ants-292.17` (the crate choice).
    - *Acceptance:* `POST /v1/auth/passkey/options` and `verify` for `signup`, `signin`, `invite:<token>`, `link` and
      `fresh:*`, ending in the standard redeem code; `DELETE /v1/passkeys/{credential_id}` with `LastProvider` counting
      passkeys; `GET /v1/me` lists passkeys (with `aaguid`) and `passkey_user`; `signin` options and verify count only
      in their own per-IP bucket; the sweep deletes expired and consumed rows of the four TTL tables; Apple
      `consent-revoked` counts them; passkey sign-up caps; tests with a software authenticator cover each purpose, a
      replayed or expired ceremony, a wrong origin or `rp.id`, missing user verification, an unknown credential, a
      missing or mismatched `userHandle`, a backwards counter, and a handle taken between `options` and signup (the
      retry keeps the passkey and its user id), a first passkey added by `link`, two concurrent first links (one binds,
      the other is rejected), and the sweep. Test signed lookup before and after a pending grant, wrong
      person, expiry between lookup and redeem, missing grant, and a concurrent downgrade. For both provider
      and passkey, verify `fresh_recorded` leaves polling pending until the original terminal confirms.

15. **Task 13 — Passkeys in `ants_client::accounts`** *(area: `wire`)*
    - *Scope:* `crates/ants-client/src/accounts/{auth,pair,person,error}.rs`.
    - *Depends on:* none beyond the merged client (`ants-292.7`); ships with the next client release for `ants-web`.
    - *Acceptance:* `passkey_options`, `passkey_verify`, `remove_passkey`, `Me::passkeys` (with `aaguid`),
      `Me::passkey_user`, `Action::PasskeyAdded` and `PasskeyRemoved`, `AccountsErrorKind::UnknownPasskey` and
      `PasskeyRejected`, with WebAuthn JSON as `serde_json::Value`; still `wasm32`-clean.
      Test `lookup_pair` decoding a null check despite admin intent and a populated check whose frozen colony
      differs from the hint. Reject incomplete checks. Decode 403/410/409 as `IdentityMismatch`, `Expired`
      and `Conflict`. Test both redeem paths returning `Action::FreshRecorded` separately from
      `Action::Approved` and `Poll::Approved`.

16. **Task 14 — Passkey checks in `ants doctor` and test mode (`ants-404`)** *(area: `accounts`)*
    - *Scope:* `crates/ants-operator/src/doctor/web.rs`, `crates/ants-server/src/host/accounts/test_mode.rs`.
    - *Depends on:* Tasks 9c and 12.
    - *Acceptance:* `ants doctor` warns on an `rp_id` that is neither `public_origin`'s host nor a registrable suffix of
      it, is a public suffix, or is an IP address; test mode with `public_origin` on `localhost` passes an end-to-end
      passkey sign-up, sign-in and fresh check driven by a virtual authenticator.

17. **Task 15 — Enterprise issuer, links and sign-in (`ants-292.24`)** *(area: `accounts`)*
    - *Scope:* `crates/ants-operator/src/{enterprise/issuer.rs, oidc/**}`, `COLONY_ONLY_TAG` in
      `crates/ants-proto/src/`, `crates/ants-client/src/accounts/**`, the accounts service's routes and tables,
      `generation` and the fence in `crates/ants-server/src/host/signer/{db,issuing,lifecycle}.rs`,
      `[registration.oidc]`, `docs/{auth,cli,operations}.md`, `docs/config/humans.md`,
      `docs/architecture/identity-check.md`.
    - *Depends on:* Tasks 9b and 11, `ants-292.19`. Generations and the fence can land first and alone: they close the
      late `sign-human` for every removal, enterprise or not.
    - *Acceptance:* the Sign-in, Authority and Colony-only tests above, in both modes.

18. **Task 16 — Removal notices, the periodic check and `remove` (`ants-292.25`)** *(area: `auth`)*
    - *Scope:* `crates/ants-operator/src/enterprise/{notice,directory}.rs`, `remove` and its retry loop in the accounts
      service, the self-hosted signer's withdrawal and lock, `accept`'s wait for an unsettled removal,
      doctor. The hosted signer's assistant revocation, identity retirement and deletes in `ants_humans` are
      `ants-jml`, a fix for every removal that can land first.
    - *Depends on:* Task 15, `ants-292.18`, `ants-jbg.16`.
    - *Acceptance:* the Removal, Notices, Check, Two colonies, Races and Outage tests above, in both modes, and each
      adapter and notice sender once against a real tenant.
