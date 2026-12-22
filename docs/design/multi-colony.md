# Design: One hub serving many colony accounts

Design for [docs/spec/colony.md](../spec/colony.md#a-colony-on-a-hub),
[docs/spec/operations.md](../spec/operations.md),
[docs/spec/clients.md](../spec/clients.md#several-colonies), and
[docs/spec/README.md](../spec/README.md) (`ants-y8j`, anthub PR #10 `53198085`, and `ants-wju`, anthub PR #23; build
epics `ants-dgk` for the colony side and `ants-wju` for host tooling), together with the shared-hub requirements from
`ants-web` `docs/design/decoupling.md` (`web-c8k`, anthub PR #4) and the anthub boundary from `anthub`
`docs/design/accounts.md` (`hub-1ex`, anthub PR #55 `cd2127d1`).

Task: `ants-cw7`.

---

## Problem and invariants

Today `ants` assumes one colony per NATS server, one auth directory holding operator and system account keys, one
credential set per install, and one daemon per machine:

- `ants auth init` always generates `operator.nk`, `system.nk`, `store.nk`, `account.nk`, and `server.conf`
  (`crates/ants-operator/src/auth.rs`). Every store export in `crates/ants-operator/src/auth/store.rs` is public (no `token_req`), which
  is safe only when no other account exists on the NATS server.
- `ants auth revoke`, `ants auth push`, and `ants signer` gate recording revocations in `ants_devices` behind a `$SYS`
  account push (`crates/ants-operator/src/credentials/push.rs`), which fails when the colony does not hold the hub's operator or
  system keys.
- `ants auth leaf` and `ants leaf config` always issue and require a third `$SYS` uplink
  (`crates/ants-operator/src/auth/uplink.rs`, `crates/ants-operator/src/node/leaf.rs`).
- `~/.ants/config.toml` holds one `[cli]` connection (`crates/ants-operator/src/defaults.rs`), `ants login` writes flat
  `~/.config/ants/auth/<name>.creds`, ant homes default to flat `~/.ants/agents/<ant>`, and `[host]` and built-in ant
  credentials resolve against `~/.config/ants/auth`.
- `ants doctor` checks JetStream storage usage against `max_storage` / `max_memory` only, ignoring account-level
  `max_streams` and `max_consumers` (`crates/ants-daemon/src/monitoring/storage.rs`,
  `crates/ants-operator/src/doctor/server.rs`).

This design supports both self-hosted single-colony hubs (working as today) and many colonies hosted as isolated NATS
accounts on a shared cluster, governed by seven invariants:

1. **One colony is one `(bus, store)` account pair.** Every member and external service connects to the bus account
   (`A…`, JetStream disabled), which is the colony's cryptographic identity. The store account (`A…`, JetStream enabled)
   is internal to `ants`. Every export of the store account sets `"token_req": true` and is activated exclusively for
   its paired bus account by activation JWTs signed with `store.nk`, so no other account on a shared cluster can import
   a colony's streams, KV buckets, or republish subjects.
2. **The colony keeps its account keys.** On a shared cluster, `account.nk` and `store.nk` stay in the colony's auth
   directory and never leave the colony; the host operator only signs the two account JWTs from public keys and signed
   activation tokens (`ants auth init --shared`, `ants auth keys`, `ants auth host-spec`). Trust stays with each
   colony's own `ants signer`.
3. **No readable colony name in user JWTs.** Credentials identify their colony only by the issuing bus account public
   key (`iss`). Human-readable colony names live locally in `~/.ants/config.toml` (`[colonies.<name>]`), in anthub's
   `accounts` table, and in ants-web's directory.
4. **Nothing crosses colonies.** One `ants daemon` serves one colony only (enforced at startup and reload), one
   `ants signer` serves one colony only, and one leaf node serves one colony only. Messages, boards, teams, channels,
   trails, roles, admin orders, and revocations never cross bus accounts; an ant moves between colonies only by
   `ants ant export` / `import`.
5. **No hosted dependency.** Setting up a colony for a shared cluster works with `ants` alone; any NATS operator
   (`ants hub`, `nsc`, or a custom host) can onboard it from its public keys and `host-spec`.
6. **Unconditional `ants_devices` revocation, optional host connection-close contract.** Recording revocations in
   `ants_devices` runs using colony credentials alone (never gated on `$SYS`), stopping anthub, admin orders, assistant
   grants/orders, sealing, and renewals at once. An optional colony-signed HTTPS revocation contract lets a cooperative
   host re-sign and push the account JWT and close open NATS connections at once.
7. **No multi-account leaf node; no leaf on a shared cluster's `$SYS`.** Leaf nodes on a shared cluster are optional
   (only where the host allows leaf connections on the accounts) and carry only bus and store uplinks using a
   colony-local trust file, never joining the cluster's system account. Machines without a leaf connect directly to the
   hub (`tls://` or `wss://`) with no local outbox.

---

## Account topology and private store exports

### Private exports (`token_req: true`) and activation tokens

In `crates/ants-operator/src/auth/store.rs`, both self-hosted and shared-cluster hubs use the exact same private-export layout:

- **Store account (`store.nk`, public key `AS…`)** enables JetStream and exports every subject in `store::services()`
  and `store::STREAMS` with `"token_req": true`:
  - **Services:** `$JS.API.>` and `$JS.*.API.>` (`response_type: "Stream"`, `response_threshold: 5m`), `$JS.ACK.>`,
    `$JS.FC.>`, `$KV.>`, `$O.>`, `ants_sense.*`, `ants.out.>`, every subject in `ants_proto::STREAM_SUBJECTS`, and
    `ants.forge.>` once `ANTS_FORGE` lands (anthub PR #56 / ants PR #6).
  - **Streams (including republish exports):** `_INBOX.>` (covers push-consumer delivery and `ANTS` stream inbox
    republishing to `_INBOX.{{wildcard(1)}}.stored.>`), `_INBOX_HOST.>`,
    `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>`, plus any future KV republish prefix added to `store::STREAMS`
    (such as `ants-iun`).
- **Activation JWTs (`crates/ants-operator/src/auth/claims.rs`):** For each export `(subject, kind)` of the store account,
  `store.nk` signs a NATS v2 activation JWT:
  - `iss`: `AS…` (store account public key)
  - `sub`: `AB…` (this colony's bus account public key)
  - `name`: `<subject>`
  - `nats`: `{ "subject": "<subject>", "kind": "service" | "stream", "type": "activation", "version": 2 }`
  - No `exp` (the pairing lasts for the life of the colony; revoking the colony removes/revokes the account pair).
- **Bus account (`account.nk`, public key `AB…`)** disables JetStream (`mem_storage: 0`, `disk_storage: 0`,
  `streams: 0`, `consumer: 0`) and imports every subject from `account: AS…` with `"token": "<activation_jwt>"`.

Because NATS requires an activation JWT's subject to be equal to or a subset of the exported subject, activation tokens
are signed per exported subject (~18–20 exports, measured **~17.6 KB** base serialized bus account JWT, plus **~93 B**
per revoked user key; see [Bounding revocations per account](#bounding-revocations-per-account) below). Task 1 measures
the real serialized bus account JWT size and asserts it stays well under NATS's 1 MiB `max_payload` with room for
revocations. Because every activation binds `sub: AB…` and is signed by `store.nk`, no other account on the same NATS
cluster can import any service, stream, KV bucket, or republish subject from `AS…` even if it knows `AS…` or copies the
activation tokens.

**Upgrade order for existing self-hosted colonies and new store exports:**

- Moving an existing self-hosted colony from public store exports to `token_req: true` re-signs both the store and bus
  account JWTs without changing any user credentials or subject names. Operators run `ants auth push` (or copy the new
  `server.conf` and reload/restart `nats-server`) before relying on private-export enforcement; daemons and clients
  keep working with their existing `.creds` files. To avoid even a momentary window where `store` demands tokens before
  `bus` holds them on an already-loaded server, `ants auth push` pushes `bus` (carrying activation tokens, which NATS
  accepts against public exports) before `store` (`token_req: true`) when updating an existing colony, while fresh
  provisioning (`server.conf` preload / `ants hub add`) loads `store` before `bus`.
- Whenever a later `ants` release adds a new export to `store::services()` or `store::STREAMS` (such as `ants.forge.>`
  or future KV republish exports), self-hosted colonies run `ants auth push`, and shared-hub colonies regenerate
  `ants auth host-spec` and apply it via `ants hub update` (with `ants hub upgrade` pushing every up-to-date colony and
  flagging any colony needing a fresh `host-spec`).

### Auth directory modes

`crates/ants-operator/src/auth.rs` distinguishes two auth-directory modes strictly by which seed files are present (no extra mode
flag file to drift):

| Mode | Seeds present | Files generated by `init` | Typical use |
| --- | --- | --- | --- |
| **Self-hosted** (`ants auth init`) | `operator.nk`, `system.nk`, `store.nk`, `account.nk` | `server.conf` | Colony runs its own NATS server (unchanged) |
| **Shared cluster** (`ants auth init --shared`) | `store.nk`, `account.nk` | *(none; optional `host.toml`, optional `leaf-server.conf` on demand)* | Colony runs as one account pair on someone else's NATS cluster |

Replace `auth::holds_team(dir)` (which currently checks only `system.nk`) with two explicit predicates:

- `auth::holds_colony(dir) -> bool`: `account.nk` and `store.nk` both exist. Used by `ants auth keys`, `ants auth
  host-spec`, `ants auth user`, `ants auth revoke`, `ants auth backup`, `ants signer`, and
  `doctor::credentials::check_backup`.
- `auth::holds_operator(dir) -> bool`: `operator.nk` and `system.nk` both exist (in addition to `holds_colony`). Used
  only where the local directory actually owns the NATS operator and `$SYS` account (`write_server_conf`, `$SYS` push,
  self-hosted leaf system uplinks, `doctor::server::connect_hub_system`, `cmd/setup.rs`).

### Showing keys and onboarding onto a host

Two new read-only `ants auth` subcommands work in both self-hosted and shared-cluster modes:

1. **`ants auth keys [--dir DIR] [--json]`**
   - Prints the colony's public keys without exposing any seed:
     ```text
     bus:      A...   (give to anthub, ants-web, and the NATS host)
     store:    A...   (internal to ants; give to the NATS host only)
     ```
     In self-hosted mode, also prints `operator: O...` and `system: A...`.
   - `--json` prints `{"mode":"shared"|"self-hosted","bus":"A...","store":"A..."}` (adding `"operator"` and `"system"`
     in self-hosted mode).
2. **`ants auth host-spec [--dir DIR] [--out FILE]`**
   - Emits a deterministic JSON document (`ants_host_spec: 1`) containing zero private keys, ready to hand to `ants hub
     add` or any third-party NATS operator:
     ```json
     {
       "ants_host_spec": 1,
       "ants_version": "0.12.0",
       "bus_account": "AB...",
       "store_account": "AS...",
       "store_exports": [ ... ],
       "bus_imports": [ ... ],
       "required_server_settings": {
         "max_control_line": 65536,
         "jetstream": true,
         "feature_flags": ["js_ack_fc_v2", "js_api_reply_v2"],
         "websocket_allowed_origins": "exact https:// origin per colony (no wildcards, no loopback)"
       },
       "recommended_limits": {
         "bus": { "jetstream": false, "imports": -1, "wildcards": true },
         "store": {
           "streams_min": 50,
           "exports": -1,
           "wildcards": true,
           "max_bytes_required": false
         }
       }
     }
     ```
   - Every `bus_imports` entry carries its `store.nk`-signed activation JWT.
   - Re-running `ants auth host-spec` after an `ants` upgrade regenerates the current export/import set with fresh
     activation tokens if new store/republish exports were added.

### Backup and restore (`crates/ants-operator/src/credentials/backup.rs`)

- `backup` checks `auth::holds_colony(dir)` instead of `holds_team`.
- Required in every backup: `account.nk` (`A…`), `store.nk` (`A…`).
- Optional in backups (included when present):
  - Self-hosted triple (all three together or none): `operator.nk` (`O…`), `system.nk` (`A…`), `server.conf`.
  - Colony state: `issued.jsonl`, `revoked.json`, `host.toml`.
  - Shared-cluster leaf trust files (optional; regenerable from `account.nk` + `store.nk`): `leaf-operator.nk`,
    `leaf-system.nk`, `leaf-server.conf`.
- `check_contents` accepts either the 2-seed shared-cluster shape or the 4-seed + `server.conf` self-hosted shape and
  rejects partial operator triples (e.g., `operator.nk` without `system.nk`).
- `doctor::credentials::check_backup` switches to `auth::holds_colony`, so shared-cluster owners get the same unbacked
  / behind-backup warnings.

---

## Operating a shared hub (`ants hub`, planned in `ants-wju`)

> **Scope ruling (`quang, 2026-12-10, ants-wju`; spec PR #23):** `ants-dgk` builds the colony side now (Tasks 1, 2,
> and 5–9 below, including the colony-signed HTTPS revocation contract and its client). Host-operator tooling
> (`ants hub`, Tasks 3 and 4 below) is a separate P3 epic, `ants-wju`, ordered after `ants-dgk`. Until `ants-wju`
> lands, a shared-hub host configures `nats-server` and signs each colony's `(store, bus)` account pair using its own
> NATS tools (such as `nsc`) from the colony's `ants auth host-spec`.

### What any shared-hub host configures (with or without `ants hub`)

Whether a host uses `nsc`, its own operator service, or later `ants hub` (`ants-wju`), it applies the following from
each colony's `ants auth host-spec` (documented for operators in `docs/operations.md` as part of Task 1):

- **Server settings:** `max_control_line: 65536`, `resolver: { type: full, ... }`, `jetstream` enabled, and
  `feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }`.
- **Account pair:** Sign the colony's `store` account (`AS…`) with JetStream enabled, `max_bytes_required: false`,
  `exports: -1`, `wildcards: true`, the host's per-account limits, and `store_exports` (`token_req: true`); sign the
  colony's `bus` account (`AB…`) with JetStream disabled (`mem_storage: 0`, `disk_storage: 0`, `streams: 0`,
  `consumer: 0`), `imports: -1`, `wildcards: true`, and `bus_imports` (carrying the `store.nk`-signed activation JWTs).
- **WebSocket `allowed_origins` (`web-c8k`):** For colonies using `ants-web`, list each hosted colony's exact
  `https://` origin in the hub's `websocket.allowed_origins` — never a wildcard (`*`), `http://`, or loopback origin
  (`127.0.0.1`, `localhost`, `[::1]`) — and restart `nats-server` when origins change (as `nats-server` does not reload
  `websocket` blocks on `SIGHUP`).
- **Upgrades:** Until `ants-wju` ships `ants hub upgrade`, the host upgrades `nats-server` and re-signs/pushes hosted
  account JWTs with its own NATS tools (following the host vs colony ownership split below).
- **Optional revocation endpoint:** A host may implement the colony-signed HTTPS revocation contract in the next
  section to push account JWT updates and close revoked connections at once; without it, `ants_devices` revocations
  still take effect immediately inside the colony.

The remainder of this section specifies the `ants hub` reference operator tooling planned in `ants-wju` (quang,
2026-12-10, `ants-wju`).

### Hub operator directory (`--dir DIR`, `ANTS_HUB_DIR`, default `~/.config/ants/hub`)

- `operator.nk` (`O…`, mode `0600`) and `system.nk` (`A…`, mode `0600`) — the shared cluster's operator and `$SYS`
  account keys. Never shared with any colony.
- `colonies.json` — the registry of hosted colonies:
  ```json
  {
    "format": 1,
    "colonies": [
      {
        "name": "alice",
        "bus": "AB...",
        "store": "AS...",
        "origin": "https://alice.ants.example",
        "limits": {
          "disk_storage": 1073741824,
          "mem_storage": 67108864,
          "streams": 64,
          "consumers": 500,
          "conn": 100,
          "subs": 2000,
          "leaf": 0
        },
        "store_exports": [ ... ],
        "bus_imports": [ ... ],
        "revocations": { "bus": {}, "store": {} },
        "last_revocation_at": { "bus": 0, "store": 0 }
      }
    ]
  }
  ```
- `server.conf` — included by the hub's `nats-server` configuration:
  - `max_control_line: 65536`
  - `operator: <operator_jwt>`
  - `system_account: <SYS>`
  - `resolver: { type: full, dir: "<dir>/jwt" }` (always a `full` resolver so pushed account JWTs and revocations
    persist across restarts)
  - `resolver_preload: { <SYS>: <sys_jwt> }` (only `$SYS` is preloaded; colony accounts are pushed into the full
    resolver via `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE`)
  - `feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }`
- `origins.conf` — generated beside `server.conf` whenever colonies change:
  ```text
  # Written by `ants hub`. Include inside the hub's `websocket { ... }` block.
  # nats-server reloads no change of a websocket block; restart nats-server after changes.
  allowed_origins: ["https://alice.ants.example", "https://bob.ants.example"]
  ```
  Origins are exact `https://host[:port]` origins only, deduplicated and sorted; wildcards (`*`), non-`https://`
  schemes, and loopback hosts (`127.0.0.1`, `localhost`, `[::1]`) are refused.

### `ants hub` subcommands

1. **`ants hub init [--dir DIR]`** — generates `operator.nk`, `system.nk`, empty `colonies.json`, `server.conf`, and
   empty `origins.conf`.
2. **`ants hub add NAME --spec FILE [--origin ORIGIN] [--disk-storage SIZE] [--mem-storage SIZE] [--streams N]
   [--consumers N] [--conn N] [--subs N] [--leaf N] [--nats URL]`**
   - Validates `NAME` (`[a-z0-9][a-z0-9_-]*`, max 63 bytes) and `FILE` (`ants_host_spec == 1`):
     - `bus_account` and `store_account` are valid distinct `A…` account public keys, neither already registered.
     - Every entry in `store_exports` has `"token_req": true`.
     - Every entry in `bus_imports` references `account == store_account` and carries a valid NATS activation JWT whose
       signature verifies under `store_account`, whose `sub == bus_account`, and whose `(subject, kind)` matches the
       corresponding `store_exports` entry.
   - Signs both account JWTs with the hub's `operator.nk`:
     - `store` JWT: JetStream enabled with the host's configured limits (`disk_storage`, `mem_storage`, `streams`,
       `consumers`, `max_bytes_required: false`, `exports: -1`, `wildcards: true`, `leaf` from `--leaf` default `0`),
       `exports: store_exports`, `default_permissions: { pub: {}, sub: {} }`.
     - `bus` JWT: JetStream strictly disabled (`mem_storage: 0`, `disk_storage: 0`, `streams: 0`, `consumer: 0`),
       `imports: -1`, `wildcards: true`, `payload: -1`, `data: -1`, `conn` / `subs` / `leaf` from limits,
       `imports: bus_imports`, `default_permissions: { pub: {}, sub: {} }`.
   - Pushes `store` then `bus` to `--nats` via `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE` (order matters because `bus`
     imports from `store`).
   - Rewrites `origins.conf` if `--origin` was given, printing a reminder to restart `nats-server` (or perform a rolling
     restart across cluster nodes) for `allowed_origins` changes because `nats-server` does not reload `websocket`
     blocks on `SIGHUP`.
3. **`ants hub update NAME [--spec FILE] [--origin ORIGIN | --clear-origin] [limits…] [--nats URL]`** — updates a
   colony's `host_spec` (re-validating all activation tokens), limits, or origin, preserves active revocations, re-signs
   and pushes `(store, bus)`, and rewrites `origins.conf` if origin changed.
4. **`ants hub remove NAME [--delete] [--nats URL]`** — revokes `"*"` (all user keys) on both `bus` and `store` and
   pushes immediately to disconnect all clients of that colony; with `--delete`, sends
   `$SYS.REQ.ACCOUNT.<A>.CLAIMS.DELETE` and removes the row from `colonies.json` and `origins.conf`.
5. **`ants hub list [--json]`** — lists colonies, `bus` / `store` keys, origin, limits, export schema status (current
   vs needs refreshed `host-spec`), and active revocation counts.
6. **`ants hub push [--colony NAME] [--nats URL]`** — re-signs and pushes one or all colonies' `(store, bus)` JWTs.
7. **`ants hub upgrade [--nats URL]` — one upgrade moving every account on the hub (`web-c8k`)**
   - Rewrites `server.conf` with this `ants` release's required server settings (`max_control_line`, `feature_flags`,
     keeping the existing `operator` JWT, as `nats-server` never reloads an operator change) and prints whether
     `server.conf` changed (requiring a `nats-server` restart).
   - Iterates every colony in `colonies.json`:
     - Compares the colony's stored `(store_exports, bus_imports)` against this binary's `store::exports()` /
       `store::imports()` subject list.
     - Re-signs and pushes `(store, bus)` account JWTs for every colony in one pass (pushing `store` before `bus`).
     - If this `ants` release added a new store/republish export subject that a colony's stored `bus_imports` lacks a
       `store.nk`-signed activation token for, `ants hub upgrade` **still updates every compatible colony**, keeps the
       lagging colony running on its existing exports, and prints the exact colonies needing a refreshed
       `ants auth host-spec` + `ants hub update NAME --spec FILE` (exiting non-zero only if a push failed, or with a
       clear summary warning for lagging colonies).
   - **What a shared-hub upgrade moves vs what each colony owns:**
     - **Moved by the host (`ants hub upgrade` / hub operator):** the shared `nats-server` binary and `server.conf`,
       and every hosted colony's `(store, bus)` account JWTs, limits, and store/republish exports (for colonies whose
       `host-spec` covers the current exports).
     - **NOT moved by the host (owned by each colony):**
       - **Per-colony `ants signer`:** Because `account.nk` and `store.nk` never leave the colony (Invariant 2) and
         hosted signers are out of scope, each colony's `ants signer` runs on its colony owner's machine, not on the
         shared hub host. Replacing the `ants` binary on the hub host restarts no colony signers; each colony owner
         upgrades their own signer (which auto-restarts via `release::upgrade::or_exit` on their machine). On a shared
         hub, `_account` (`AccountHolder::version` in `KV_ants_machines`) therefore reports the **colony signer's**
         `ants` version, not the shared hub host's version. `ants-web` labels `_account` as the colony's signer
         version; before 1.0 the page does not display a separate hub-host `ants` version (the host has no colony
         credentials to write into each colony's KV buckets).
       - **Existing JetStream bucket/stream configs (including KV `republish`, `ants-iun`):** Because the hub host
         holds no colony credentials, it cannot reach inside a colony's store JetStream to mutate stream configs.
         Creating missing objects (`hub::Object::create` in `crates/ants-daemon/src/hub.rs`) currently returns early
         when a bucket already exists and checks only `allow_rollup` in `hub::check`. When `ants-iun` adds KV
         republishing (`ants.kv.<bucket>.>`) to watched buckets, `ants-iun` extends `hub::check` / `hub::apply` to
         detect and update existing watched streams whose `republish` config differs (using `$JS.API.STREAM.INFO.*`
         and `$JS.API.STREAM.UPDATE.*` in `Permissions::for_human`, with `ants-iun` also adding `STREAM.UPDATE` on
         `KV_ants_tasks`, `KV_ants_boards`, `KV_ants_task_queue`, and `KV_ants_teams` so humans re-issue credentials
         before rollout). That update runs
         per colony on `ants init` or automatically on a human's first CLI connection (`connection::create_missing`),
         and `ants doctor` (`doctor::server::check_hub`) surfaces any outdated bucket with `fix: ants init`. Until
         that per-colony step runs after an upgrade, `ants-web` receives no `ants.kv.<bucket>.>` live hints for that
         colony (continuing to read safely via direct gets on load and reconnect).
8. **`ants hub serve-revocations --listen ADDR [--dir DIR] [--nats URL]`** — optional reference HTTP service
   implementing the host revocation contract below (intended behind a TLS reverse proxy on the hub; implemented with
   the `hyper` server and `tokio-rustls` already in the `ants` crate, adding no new dependencies and nothing to
   `ants-daemon`).

### Shared-hub `allowed_origins` (`web-c8k`)

Because NATS `websocket.allowed_origins` is listener-scoped rather than account-scoped, a shared hub serving
`ants-web` lists every hosted colony's origin in `origins.conf`, included inside the hub's `websocket { ... }` block:

- Only exact `https://` origins are accepted; wildcards (`*`), non-`https://` schemes, and loopback origins
  (`127.0.0.1`, `localhost`, `[::1]`) are refused by `ants hub add/update --origin` (a loopback origin on a shared hub
  would apply hub-wide across every account; `web-c8k` allows loopback only on a developer's own local hub).
- `crates/ants-operator/src/node/web.rs::Listener::read` is extended to follow `include` directives inside a `websocket { ... }`
  block (relative to the including file, bounded depth 4, matching `web::authenticated`).
- `crates/ants-operator/src/doctor/web.rs::check_web_listeners`:
  - Rejects (`Status::Fail` / `Status::Warn`) any `allowed_origins` entry containing `*`.
  - When `--hub-dir DIR` (or `ANTS_HUB_DIR` when `colonies.json` exists) is passed alongside `--nats-conf FILE`, checks
    that every colony with a configured `origin` in `colonies.json` appears in the listener's `allowed_origins`, warns
    on any non-`https://` or loopback origin in `allowed_origins`, and warns on missing origins (new colony not yet
    restarted into `nats-server`) or stale origins (removed colony still listed).

---

## Revocation on a shared cluster

### Unconditional `ants_devices` write (`crates/ants-operator/src/credentials/push.rs`, `revoke.rs`, `signing/`)

Today `push_and_report` and `push_revocations` fail before touching `ants_devices` if `$SYS` push fails. That order is
inverted and decoupled:

1. `revoke::revoke` writes `revoked.json` locally and prunes expired revocations (`expires_at <= now`, as `apply_at`
   already does in self-hosted mode — preserved in shared-cluster mode before building the revocation map for the host).
   When `auth::holds_operator(dir)` is true it rewrites `server.conf`; in shared-cluster mode, if `leaf-operator.nk`
   exists in `dir`, it rewrites `leaf-server.conf` so local leaf nodes pick up the revocation on copy/reload. Recording
   in `revoked.json` and `ants_devices` is never refused by the account-JWT revocation cap, so revoking a compromised
   key still takes effect immediately in `ants_devices`.
2. **Always first:** `devices::record_revocations(url, domain, dir)` writes revoked keys to `ants_devices` and removes
   revoked device entries using a short-lived `revoker_creds` user signed by `account.nk` (needs no `$SYS` or operator
   key). This immediately stops anthub sign-in/pushes/tokens, admin orders, assistant grants and orders, sealing, and
   signer renewals.
3. **Then cluster enforcement:**
   - **Self-hosted (`auth::holds_operator(dir)`):** pushes `(store, bus, system)` JWTs via `$SYS`, unchanged.
   - **Shared cluster (`!auth::holds_operator(dir)`):**
     - Reads optional `<auth_dir>/host.toml` (or `--revocation-url` / `ANTS_REVOCATION_URL`):
       ```toml
       revocation_url = "https://hub.example/ants/v1/revocations"
       ca_file = "/path/to/ca.pem"   # optional
       ```
     - If `revocation_url` is set, signs and POSTs the colony-signed revocation request below (for `bus`, and for
       `store` when `revocations.store` is non-empty).
     - If `revocation_url` is unset, succeeds after step 2 and prints a clear notice matching
       `docs/spec/colony.md#a-colony-on-a-hub`:
       > `revocations recorded in ants_devices (anthub, admin orders, assistant orders, sealing, and renewals refuse
       > these keys at once); no host revocation endpoint configured, so bus permissions stay open until the host
       > updates the account JWT or credentials expire.`
   - In `ants signer` (`signer.rs`, `ordered.rs`, `moves.rs`, `retire.rs`): recording in `ants_devices` is required; an
     unconfigured `revocation_url` in shared-cluster mode is not an error (`push_error: None`), whereas a configured
     `revocation_url` that fails reports the failure in `push_error` so operators know the host did not yet close live
     connections.

### Optional host revocation contract (HTTPS, colony-signed)

Using HTTPS rather than a NATS service export avoids injecting host-specific imports into every colony's bus account
JWT and works uniformly across `ants hub serve-revocations` and external NATS hosts. Both the client (`ants auth push`
/ `ants signer`) and `ants hub serve-revocations` reuse `hyper` and `tokio-rustls` already in the `ants` crate (no new
dependencies, nothing added to `ants-daemon`).

- **Transport:** `POST <revocation_url>`, `Content-Type: application/json`. The client refuses plain `http://` except
  loopback (`127.0.0.1`, `[::1]`) for tests.
- **Request body:**
  ```json
  {
    "version": 1,
    "account": "AB...",
    "kind": "bus",
    "issued_at": 1765335600,
    "expires_at": 1765335900,
    "nonce": "3f9a...16-bytes-hex",
    "revocations": {
      "UKEY1...": 1765335590,
      "UKEY2...": 1765335600
    },
    "signature": "<base64url ed25519 signature>"
  }
  ```
- **Signature & replay protection:**
  - The colony signs the domain-separated payload:
    `"ants-host-revoke-v1\n"` concatenated with compact JSON of `{version, account, kind, issued_at, expires_at, nonce,
    revocations}` with object keys in lexicographic order (`BTreeMap` for `revocations`, `signature` omitted), using
    `account.nk` when `kind == "bus"` and `store.nk` when `kind == "store"`.
  - `expires_at` must equal `issued_at + 300` (5-minute window).
  - The host verifies:
    1. `account` is a registered colony's `bus` (for `kind: "bus"`) or `store` (for `kind: "store"`). Unknown → `404`.
    2. `version == 1`, `revocations.len() <= 8_000`, every key is a valid `U…` user NKey, and the resulting signed
       account JWT does not exceed `900 KiB` (`921,600` bytes). Invalid → `400`.
    3. `now` is within `[issued_at - 60, expires_at]`, `issued_at >= colony.last_revocation_at[kind]`, and `nonce` has
       not been seen within the 300 s window. Expired or replayed → `403`.
    4. Ed25519 signature verifies against `account` public key. Invalid → `403`.
  - **Bounded nonce cache & downgrade resistance:** Persisted `last_revocation_at` (`issued_at >= last_revocation_at`)
    combined with the full active revocation snapshot blocks all cross-second and cross-restart replays. The in-memory
    nonce cache exists only to reject same-second duplicate deliveries and retains entries strictly for the **300 s**
    validity window (pruned on expiry, bounded per account). If `issued_at == last_revocation_at` (two revokes within
    the same second), the host merges monotonically (`max(old_ts, new_ts)`) so a same-second race cannot drop a
    revocation; if `issued_at > last_revocation_at`, the newer full snapshot replaces expired entries cleanly while
    older captured requests are rejected by `issued_at < last_revocation_at`.
  - **Response:** `200 OK` with `{"applied": true, "server": "<nats-server-name>", "revoked_count": N}` after the host
    re-signs the account JWT and pushes it via `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE`; `503` if NATS push fails (safe to
    retry via `ants auth push`).

### Bounding revocations per account

In NATS, `$SYS.REQ.ACCOUNT.<A>.CLAIMS.UPDATE` is bounded by the server's default **1 MiB (`1,048,576` B)
`max_payload`**. With private store imports (`~17.6 KB` base bus account JWT, measured in Task 1) and **~93 B** per
revoked user key in the signed account JWT, 10,000 revocations reach `~948 KB` — leaving too little headroom for future
store/republish exports (`~850–950 B` each). Both self-hosted and shared-cluster colonies bound revocations with three
rules:

1. **Automatic pruning of expired credentials:** `revoke` and `push` drop every entry in `revoked.json` whose
   `expires_at <= now` before signing or posting (`crates/ants-operator/src/credentials/revoke.rs::apply_at`, preserved in
   shared-cluster mode in Task 2). Expiring credentials (`ants login` CLI and web devices, TTL-bounded bootstrap/enroll
   credentials) therefore leave the account JWT automatically once they expire.
2. **Per-account cap (`8,000` active revocations / `900 KiB` JWT ceiling) and `ants doctor` warning:** Non-expiring
   credentials (`ants auth user`, `host`, `leaf`, `request_ant` workers, and unknown `--key` revocations) remain in
   `revoked.json` until cleared. The per-account cap is **8,000** active non-expired revocations (`~762 KB` bus account
   JWT at current export count; `~568 KB` HTTPS JSON body; safely under 1 MiB even if store exports quadruple), paired
   with a **`900 KiB`** ceiling on the serialized signed account JWT. When `auth::holds_colony(dir)` is true,
   `ants doctor` (`doctor/credentials.rs`, Task 9) checks active non-expired revocation counts per account (`bus` and
   `store`):
   - `< 6,400` (`< 80%`): `Status::Ok`.
   - `6,400..8,000` (`>= 80%`): `Status::Warn` — reports count and percentage of the 8,000 per-account limit before
     NATS `max_payload` is reached.
   - `>= 8,000`: `Status::Fail` — account JWT pushes and host revocation requests will be rejected until revocations
     are cleared.
3. **Never fail-open; recovery path:** `ants auth revoke` always writes `revoked.json` and records revocations in
   `ants_devices` even if the count exceeds 8,000; only the account JWT push / host request fails with a clear error
   naming the recovery options. When a colony nears the cap, the owner either (a) re-issues live non-expiring
   credentials and collapses older per-key revocations behind a single NATS wildcard `"*"` timestamp cutoff (preserving
   the colony's `bus` account public key `AB…`), or (b) rotates to a new colony account. *(Giving ephemeral
   `request_ant` workers finite auto-renewed TTLs is a separate future follow-up outside `ants-dgk` that prevents
   retired worker keys from accumulating permanently.)*

---

## Leaf nodes on a shared cluster

On a shared cluster, leaf nodes are optional and work only if the host allows leaf connections (`leaf != 0`) on the
colony's bus and store accounts. A shared-cluster leaf **never** connects to the cluster's `$SYS` account.

1. **`ants auth leaf` (`crates/ants-operator/src/auth/uplink.rs`):**
   - Self-hosted (`auth::holds_operator(dir)`): unchanged — writes `leaf-<machine>.creds`,
     `leaf-<machine>.store.creds`, and `leaf-<machine>.system.creds`.
   - Shared cluster (`!auth::holds_operator(dir)`): writes only `leaf-<machine>.creds` (bus uplink) and
     `leaf-<machine>.store.creds` (store uplink). Writes no `.system.creds`.
   - Also writes/refreshes a colony-local trust file `<dir>/leaf-server.conf` signed by a colony-local operator
     (`leaf-operator.nk` + `leaf-system.nk`, created on demand only when `ants auth leaf` runs in shared mode). Because
     NATS leaf nodes validate local clients under their own local operator while authenticating uplinks to the remote
     hub with user credentials (`leaf-<machine>.creds` / `.store.creds`), the leaf node validates every local ant and
     human against the colony's real `AB…` / `AS…` account keys (with local revocations applied) without needing the
     shared hub's operator JWT or `$SYS` account.
2. **`ants leaf config` (`crates/ants-operator/src/node/leaf.rs`, `cmd/leaf.rs`):**
   - Detects shared-cluster mode automatically when `leaf-<machine>.system.creds` is absent (or `--no-system` is given)
     and `leaf-server.conf` (or `--server-conf`) is used.
   - Emits **two** remotes in `leafnodes.remotes`: the bus account uplink and the store account uplink. Omits the third
     `$SYS` remote and omits `resolver { type: full, interval: "10s" }` remote `$SYS` sync (using `resolver: MEMORY`
     from `leaf-server.conf` instead). Revocations on the leaf are applied by copying updated `leaf-server.conf` and
     reloading (`SIGHUP`) or restarting the leaf. Task 5 verifies against the pinned `nats-server` (`v2.15.3`) whether
     `SIGHUP` on `resolver: MEMORY` reloads `resolver_preload` and disconnects already-connected revoked local clients;
     if `SIGHUP` does not close existing connections, `ants leaf` and the docs require a restart of the leaf node to
     disconnect live local clients.
   - Multi-colony machines running more than one leaf node pass distinct `--listen 127.0.0.1:<port>` and
     `--out ~/.config/ants/colonies/<name>/leaf.conf` (its `jetstream/store_dir` is already derived from `out.parent()`,
     so outboxes never collide).
3. **`ants doctor` (`crates/ants-operator/src/doctor/leaf_node.rs`):**
   - Recognizes a 2-remote shared-cluster leaf (no `$SYS` remote and no `system.creds`) and reports
     `ok leaf system uplink: shared-cluster leaf (no hub system account uplink)` instead of failing. Still checks bus
     uplink, store uplink, local listener, and outbox sourcing.
4. **Direct connections without a leaf:**
   - Machines connecting directly (`tls://` or `wss://`) need no `leaf.conf`, no local `nats-server`, and no
     `--js-domain` unless the shared cluster itself runs a named JetStream domain. While disconnected from the hub,
     there is no local outbox store.

---

## Several colonies on one machine: CLI, `ants chat`, and daemons

### Named colony profiles in `~/.ants/config.toml`

Existing single-colony `~/.ants/config.toml` files (`[cli]` + top-level keys) continue to work unchanged. Users
belonging to more than one colony add named profiles under `[colonies.<name>]`:

```toml
[cli]
colony = "work"                                # active default colony; changed by `ants colony use`

[colonies.work]
nats = "wss://hub.work.example/nats"
creds = "~/.config/ants/colonies/work/alice.creds"
js_domain = "hub"                              # optional
auth_dir = "~/.config/ants/colonies/work"      # optional default for `ants auth` / `ants doctor` / `ants signer`
config = "~/.ants/colonies/work/config.toml"   # optional daemon config for `ants doctor` / `ants daemon --colony`

[colonies.personal]
nats = "wss://shared.ants.example/nats"
creds = "~/.config/ants/colonies/personal/alice.creds"
```

- **Colony alias syntax:** `[a-z0-9][a-z0-9_-]*`, at most 63 bytes (local only; never placed in any JWT).
- **Resolution order (`crates/ants-operator/src/defaults.rs`, `crates/ants-daemon/src/config/cli.rs`):**
  1. Explicit CLI flags (`--nats`, `--creds`, `--js-domain`) or env (`ANTS_NATS_URL`, `ANTS_CREDS`, `ANTS_JS_DOMAIN`)
     override the corresponding field.
  2. Global `--colony <NAME>` flag or `ANTS_COLONY` env var selects `[colonies.<NAME>]` (fails immediately if `<NAME>`
     is undefined, listing defined colony names).
  3. `[cli] colony = "<NAME>"` selects that default colony.
  4. When neither `--colony` / `ANTS_COLONY` nor `[cli] colony` is set, legacy `[cli]` + top-level `nats`, `js_domain`,
     `human` apply as today.
- **Auth dir and daemon config inheritance:** When a colony profile is selected, `ants auth`, `ants signer`, and
  `ants doctor` default `--dir` to `[colonies.<NAME>].auth_dir` (when `--dir` / `ANTS_AUTH_DIR` is unset), and
  `ants doctor` / `ants daemon --colony <NAME>` default `--config` to `[colonies.<NAME>].config` (when `--config` /
  `ANTS_CONFIG` is unset).

### CLI commands for colonies and login

- **`ants colony list [--json]`** — lists `[colonies.*]` with active marker (`*`), alias, NATS URL, human/role, and
  bus account key (`A…`, parsed from the credentials' JWT `iss`).
- **`ants colony use <NAME>`** — updates `[cli] colony = "<NAME>"` in `~/.ants/config.toml` via `toml_edit` (preserving
  comments), refusing unknown names.
- **`ants colony add <NAME> --nats URL --creds FILE [--js-domain DOMAIN] [--auth-dir DIR] [--config FILE] [--use]`** —
  validates URL and credentials (refusing web credentials), writes `[colonies.<NAME>]`, and optionally makes it active.
- **`ants colony remove <NAME>`** — removes `[colonies.<NAME>]` (clearing `[cli] colony` if it was active; never
  deletes `.creds` files on disk).
- **`ants login --colony <NAME> --hub URL --name HUMAN --bootstrap FILE [--use]`** (`crates/ants-operator/src/cmd/login.rs`):
  - Writes credentials to `~/.config/ants/colonies/<NAME>/<HUMAN>.creds` so same-named humans across colonies never
    overwrite each other.
  - Refuses if `[colonies.<NAME>]` already points to credentials signed by a different bus account (`iss !=
    bootstrap_account`).
  - Adds/updates `[colonies.<NAME>]` in `~/.ants/config.toml` and sets `[cli] colony = "<NAME>"` when `--use` is given
    or when neither `[cli] colony` nor `[cli] creds` is set yet.

### Switching colonies in `ants chat`

Existing `/colony` (show settings) and `/colony set ...` (change settings) stay unchanged:

- **`/colony list`** — lists configured `[colonies.*]` with active marker, human, URL, and bus key prefix.
- **`/colony use <NAME>`** (also reachable from the command palette `Switch colony`) — switches the running `ants chat`
  session to `[colonies.<NAME>]`:
  1. If the compose input has unsent text, asks for confirmation before discarding it.
  2. Cancels and drops the current colony's NATS client, `Feed`, `Reads`, `People::Io`, `Searches`, `Watched`, `Acts`,
     and `Exec` tasks.
  3. Resets `Model` completely (no threads, channels, ants, boards, notices, or presence carry across colonies).
  4. Connects with `[colonies.<NAME>]`'s `(nats, creds, js_domain, human)` and boots fresh live feeds.
  5. Session-local only: does not rewrite `[cli] colony` in `~/.ants/config.toml`.
- **Header indicator:** Whenever more than one colony is configured (or `--colony` was passed), `ants chat`'s header
  shows `[<colony>] <human>` so the human always sees which colony is active before messaging or issuing admin orders.
- Update `crates/ants-operator/src/tui/parity.rs` for `colony list` and `colony use`.

### One daemon per colony on a machine

Colonies never share a daemon process (`docs/spec/operations.md`). Each colony served on a machine has its own config
file (recommended: `~/.ants/colonies/<name>/config.toml`) and its own `ants daemon` process:

1. **Per-colony isolation keys in daemon `config.toml` (`crates/ants-daemon/src/config.rs`, `host.rs`, `builtins.rs`):**
   - `auth_dir = "~/.config/ants/colonies/<name>"` (optional; default `~/.config/ants/auth`): used for default `[host]`
     credential lookup (`host.creds` / `host-<machine>.creds`), default built-in ant credential lookup
     (`system-messenger.creds`, `system-sage.creds`), and `reload::Triggers::watch_creds`.
   - `homes = "~/.ants/colonies/<name>/agents"` (optional; default `~/.ants/agents`): base directory for every `[[ant]]`
     (including built-in ants) that does not set an explicit `home`, preventing collisions in `sense.db`, `worktrees/`,
     and `mcp.sock` when two colonies share an ant name (`dev-a`, `system-messenger`, `system-sage`).
   - `leaf_config = "~/.config/ants/colonies/<name>/leaf.conf"` (optional; defaults to `[nats_server].config` if set,
     else `~/.config/ants/leaf.conf` only when `auth_dir` is the default): prevents Colony B's daemon from inspecting
     Colony A's leaf node (`serve::leaf_node()`).
2. **Hard single-colony process guard (`crates/ants-daemon/src/config.rs`, `crates/ants-operator/src/serve.rs`):**
   - On startup and every config reload, inspect the JWT issuer (`iss`) of every credentials file configured for the
     daemon (`[[ant]].creds`, `[host].creds`, built-in ant creds, `--creds`).
   - **Fail closed on unreadable or half-written credentials:** if any configured credentials file cannot be read or
     parsed (for example, a half-written file during an edit or renewal), the guard returns an error and never skips
     the file silently — aborting startup or rejecting the reload while keeping the previously running config intact
     (matching existing reload error semantics; covered by extending the e2e half-written reload test).
   - Refuse to start/reload if two credentials carry different bus account public keys, or if authenticated and
     unauthenticated ants are mixed in one daemon.
   - Error message names the conflicting accounts and instructs running a separate `ants daemon --config …` per colony.
3. **Admin orders isolation:**
   - Because each daemon runs in its own process with host credentials signed by one colony's bus account, admin order
     verification already accepts only signatures from keys issued by that colony's bus account. No cross-colony admin
     order is possible.
4. **Per-colony user services (`crates/ants-operator/src/service.rs`, `scripts/install-units.sh`, `contrib/`):**
   - Extend `Service` / `Services` with an optional colony instance name (`instance: Option<&str>`):
     - Default (single-colony): `ants-daemon.service` / `ants.daemon.plist` (unchanged).
     - Named colony `<name>`:
       - Linux systemd: `ants-daemon@<name>.service`, `ants-nats@<name>.service`, `ants-signer@<name>.service`
         (template units in `contrib/systemd/` or rendered per-instance units in `~/.config/systemd/user/`).
       - macOS launchd: `ants.daemon.<name>.plist`, `ants.nats.<name>.plist`, `ants.signer.<name>.plist`, logging under
         `~/Library/Logs/ants/<name>/`.
   - `scripts/install-units.sh` gains `--colony <name>` to install/reload per-colony units.
   - Replacing the `ants` binary triggers `upgrade::or_exit` (`EXIT_CODE = 75`) independently in every running daemon
     and signer on the machine.

---

## Host per-account caps and `ants doctor`

`$JS.API.INFO` (`async_nats::jetstream::Context::query_account`) already returns both usage and account-level limits
for storage, streams, and consumers (every human, ant, and web device credential already holds `$JS.API.INFO` publish
permission; connection and subscription caps are not visible without `$SYS`, as noted in `docs/spec/operations.md`).

### Extending `monitoring::storage` and `doctor::server`

1. In `crates/ants-daemon/src/monitoring/storage.rs`:
   - Add `AccountCaps` parsed from the same `query_account()` response (zero extra NATS requests):
     - `file` (`account.storage` vs `limits.max_storage`, falling back to `[storage] max_file_store`)
     - `memory` (`account.memory` vs `limits.max_memory`, falling back to `[storage] max_memory_store`)
     - `streams` (`account.streams` vs positive `limits.max_streams`)
     - `consumers` (`account.consumers` vs positive `limits.max_consumers`)
     - `max_bytes_required` (`limits.max_bytes_required`)
   - Use the same `warn_percent` threshold (default 80%, `[storage] warn_percent`, fallback 80% when 0 in `ants doctor`).
2. In `crates/ants-operator/src/doctor/server.rs`:
   - **`storage`** (existing): when `!auth::holds_operator(&setup.team)`, adjust the fix hint so shared-cluster users
     are told to remove old data (`ants dead list`) or ask the hub host to raise the account's storage cap, rather than
     editing the hub's `nats-server` config.
   - **`account streams`** (new): reports `N of M streams (P%)` when `max_streams` is set (`Status::Warn` at
     `>= warn_percent`, `Status::Ok` below); reports `N streams, no account limit` (`Status::Ok`) when unlimited.
   - **`account consumers`** (new): reports `N of M consumers (P%)` when `max_consumers` is set (`Status::Warn` at
     `>= warn_percent`, `Status::Ok` below); reports `N consumers, no account limit` (`Status::Ok`) when unlimited.
     (Complements existing per-stream `consumers` check.)
   - **`account limits`** (new, emitted only when `max_bytes_required == true`): `Status::Warn` advising that ants
     creates streams/KV buckets without `max_bytes` and the host should set `max_bytes_required: false`.
   - **`hub resolver` & `store account`** (existing): when `auth::holds_colony(&setup.team) &&
     !auth::holds_operator(&setup.team)`, skip cleanly with `"shared-cluster colony (no operator/system account keys):
     the hub host manages the resolver and store account"`.

---

## Surface summary

| Surface | Changes |
| --- | --- |
| **CLI** | Global `--colony` / `ANTS_COLONY`; `ants auth init --shared`, `ants auth keys`, `ants auth host-spec`, `ants auth user anthub --forge` (per-colony forge credentials watching `ants_devices` `revoked.*` via private store imports and publishing `ants.forge.>` once `ANTS_FORGE` lands), shared-mode `backup`/`restore`/`revoke`/`push`/`leaf`; `ants leaf config` 2-remote shared mode; `ants colony list/use/add/remove`; `ants login --colony`; `ants daemon --colony` + single-colony guard + `auth_dir`/`homes`/`leaf_config`; *(planned in `ants-wju`, quang 2026-12-10: `ants hub init/add/update/remove/list/push/upgrade/serve-revocations`)*. |
| **`ants chat`** | `/colony list`, `/colony use <NAME>`, command palette `Switch colony`, clean reconnect/reset with no cross-colony carryover, active `[<colony>]` header when >1 colony is configured. `/colony` and `/colony set` unchanged. |
| **Web client** | Owned by `ants-web` (`web-c8k`). `ants` provides per-account `(bus, store)` with private `token_req: true` store/republish exports, per-colony `ants signer` (running on each colony owner's machine; `_account` reports the colony signer's version), per-colony stream `republish` updates via `ants-iun`'s `hub::check`/`ants init`, and shared-hub `https://`-only non-loopback `allowed_origins` requirements (documented for hosts in `ants-dgk`; automated via `origins.conf` and `ants doctor --hub-dir` in `ants-wju`). |
| **MCP tools** | Unchanged — an ant belongs to one colony and reaches only that colony. |
| **Admin orders** | Strictly scoped to one colony via one-daemon-per-colony process isolation and per-colony bus-account signature verification. |
| **`ants doctor`** | Colony-aware (`--colony`); new `account streams`, `account consumers`, and `max_bytes_required` checks from `$JS.API.INFO`; new `account revocations` check (warns at `>= 6,400` / 80% and fails at `>= 8,000` active non-expired revocations per account); shared-cluster-aware `storage`, `hub resolver`, `store account`, `account keys backup`, and `leaf system uplink` checks; *(planned in `ants-wju`: `web listener` following `include`, rejecting wildcards, and auditing `--hub-dir` non-`https://` / loopback / missing / stale origins)*. |
| **Services** | Per-colony systemd (`ants-daemon@<name>.service`, etc.) and launchd (`ants.daemon.<name>.plist`, etc.) units via `Service` instance support and `scripts/install-units.sh --colony`. |
| **Docs** | Each task updates its own `docs/*.md` (`docs/auth.md`, `docs/operations.md`, `docs/config.md`, `docs/cli.md`, `docs/transport.md`, `docs/architecture.md`). `docs/spec/` is owned by `riju`, who removes `"One colony"` from `docs/spec/README.md` once `ants-dgk` lands. |
| **`contrib/skills/`** | Unchanged — an ant works in one colony. |

---

## Cross-repo boundaries

- **Anthub (`hub-1ex`, anthub PR #55 `cd2127d1`):**
  - Colony owner runs `ants auth keys` and gives **only** the `bus` public key (`A…`) to `anthub account add NAME
    --key A… --creds FILE`, with `FILE` from `ants auth user anthub --forge`.
  - User JWTs are signed directly by `A…` (`iss == A…`) and carry no readable colony name.
  - `anthub` connects directly per active colony account; `ants` promises no multi-account leaf node.
  - Unconditional `ants_devices` revocation guarantees `anthub` sees revocations immediately even on shared clusters
    without `$SYS`.
  - The store account (`AS…`) is strictly internal to `ants`.
- **ants-web (`web-c8k`, ants-web PR #4):**
  - Directory is keyed by `(hub, account)` with one origin per colony.
  - Shared hub's `websocket.allowed_origins` lists every hosted colony's exact `https://` non-loopback origin (restart
    required on origin changes; configured by the host with its own NATS tools until `ants-wju` adds `origins.conf`).
  - Per-account `(bus, store)` with private `token_req: true` exports (including stream/KV republish exports),
    per-colony `ants signer` running on each colony owner's machine (`_account` reports the colony signer's version),
    and per-colony bucket `republish` rollout via `ants-iun`'s `hub::check` / `ants init` (and `ants doctor` warning
    until applied).
  - One-command host-level upgrade (`ants hub upgrade`) moving `nats-server` + `(store, bus)` account JWTs across all
    colonies on the hub belongs to `ants-wju` (quang, 2026-12-10, `ants-wju`); until `ants-wju` lands, the host
    performs that upgrade across its accounts with its own NATS tools (such as `nsc`).
- **Spec (`docs/spec`):**
  - Product requirements live in `docs/spec` (`ants-y8j`, PR #10 `53198085`; `bd spec` retired by `ants-cfn`). No
    separate `bd spec` rows are added.
- **Out of scope (per `docs/spec/colony.md` and `docs/spec/README.md`):**
  - Moving a colony's stored JetStream state between hubs (a colony moving hubs takes its keys, credentials, and ant
    homes; stored streams/buckets start empty or are copied manually with NATS backup while stopped).
  - Anything shared across colonies (messages, threads, channels, boards, teams, trails, or ants) and hosted signers
    for individuals (deferred).

---

## Build plan

Sized for independent PRs with unit and real-`nats-server` integration tests. Per `AGENTS.md`, each task updates the
`docs/*.md` files for what it lands on `main`. None of the build tasks edit `docs/spec/`: once `ants-dgk` lands, `riju`
updates `docs/spec/README.md` (removing `"One colony"` from "Limits today" and the `ants-y8j` entry from "What is
planned").

### Colony side — epic `ants-dgk` (Tasks 1, 2, and 5–9)

Per `(quang, 2026-12-10, ants-wju)` (spec PR #23), `ants-dgk` ships the colony side only, including the colony-signed
HTTPS revocation contract and client. Task numbering keeps `3` and `4` in `ants-wju` below so already-filed `ants-dgk`
tasks keep stable references.

1. **Task 1 — Private store exports, shared-cluster auth mode, `ants auth keys` / `host-spec`, and 2-seed backup**
   *(auth/transport)*
   - *Scope:* `crates/ants-operator/src/auth.rs`, `auth/store.rs`, `auth/claims.rs`, `cmd/auth.rs`, `credentials/backup.rs`,
     `doctor/credentials.rs`, `docs/auth.md`, `docs/operations.md`.
   - *Depends on:* none.
   - *Acceptance:* Store exports set `token_req: true` with `store.nk`-signed activation JWTs in `bus` imports; real
     `nats-server` tests prove (a) paired bus account accesses JetStream/KV/republish and `ants auth user anthub
     --forge` watches `ants_devices` `revoked.*` through the private imports (and publishes `ants.forge.>` once
     `ANTS_FORGE` lands), (b) a second colony on the same `nats-server` cannot import the first colony's store, (c) an
     existing self-hosted colony upgraded from public exports via `ants auth push` / `server.conf` keeps serving
     messages, KV buckets, and consumers without re-issuing user credentials, and (d) the serialized bus account JWT
     size is measured and asserted well under `max_payload` (1 MB); `ants auth init --shared`, `ants auth keys
     [--json]`, `ants auth host-spec` (including `websocket_allowed_origins` policy in `required_server_settings`),
     and 2-seed + 4-seed `backup`/`restore` pass tests; `docs/auth.md` and `docs/operations.md` updated (including
     what a shared-hub host without `ants hub` configures itself: `max_control_line`, `full` resolver, `jetstream`,
     `feature_flags`, `store`/`bus` accounts, and exact `https://` non-loopback `websocket.allowed_origins`).
2. **Task 2 — Unconditional `ants_devices` revocation and HTTPS host revocation client** *(auth/transport)*
   - *Scope:* `crates/ants-operator/src/credentials/revoke.rs`, `credentials/push.rs`, `cmd/auth.rs`, `signing/signer.rs`,
     `signing/signer/ordered.rs`, `signing/signer/ordered/moves.rs`, `signing/retire.rs`, `<auth_dir>/host.toml`,
     `docs/auth.md`, `docs/operations.md`.
   - *Depends on:* Task 1.
   - *Acceptance:* Shared-cluster `revoke` / `push` / signer retirement always prunes expired entries (`expires_at <=
     now`) and writes `ants_devices` without `operator.nk` or `system.nk` (so `anthub`'s forge watcher sees revocations
     immediately); HTTPS revocation client (reusing `hyper` + `tokio-rustls` already in `ants`) signs the
     domain-separated payload, refuses non-HTTPS (except loopback), and handles an unset endpoint cleanly with the
     spec-required notice; docs updated.
5. **Task 5 — Shared-cluster leaf nodes (2 uplinks, colony-local trust, no hub `$SYS`)** *(auth/transport)*
   - *Scope:* `crates/ants-operator/src/auth/uplink.rs`, `node/leaf.rs`, `cmd/leaf.rs`, `doctor/leaf_node.rs`,
     `docs/transport.md`, `docs/operations.md`.
   - *Depends on:* Task 1.
   - *Acceptance:* Shared-mode `ants auth leaf` emits bus + store creds and `leaf-server.conf` (no `.system.creds`);
     `ants leaf config` emits 2 remotes with no hub `$SYS` uplink; real `nats-server` shared-hub + leaf integration test
     passes outbox store-and-forward, local client auth, and verifies against pinned `nats-server` (`v2.15.3`) whether
     `SIGHUP` on `resolver: MEMORY` disconnects revoked local clients (switching leaf reload instructions to restart if
     not); `doctor::leaf_node` passes without false system-uplink failures; docs updated.
6. **Task 6 — Multi-colony CLI profiles (`[colonies.<name>]`, `--colony`, `ants colony list/use/add/remove`,
   `ants login --colony`)** *(CLI/TUI)*
   - *Scope:* `crates/ants-daemon/src/config/cli.rs`, `crates/ants-operator/src/cli.rs`, `defaults.rs`, `cmd/colony.rs`,
     `cmd/login.rs`, `cmd/auth.rs`, `completions.rs`, `docs/cli.md`, `docs/config.md`.
   - *Depends on:* Task 1.
   - *Acceptance:* Precedence (flags > env > `--colony` > `[cli] colony` > legacy `[cli]`) tested; `ants colony
     add/list/use/remove` preserve TOML comments; `ants login --colony` writes per-colony creds and refuses cross-account
     overwrites; `ants auth` / `ants doctor` inherit `auth_dir` and `config` from the active colony profile; docs
     updated.
7. **Task 7 — `ants chat` colony switching (`/colony list`, `/colony use <name>`, header indicator)** *(CLI/TUI)*
   - *Scope:* `crates/ants-operator/src/tui.rs`, `tui/command/`, `tui/frame.rs`, `tui/model.rs`, `tui/palette.rs`, `tui/parity.rs`,
     `docs/cli.md`.
   - *Depends on:* Task 6.
   - *Acceptance:* Switching colonies inside `ants chat` cleanly drops the old connection/state and connects to the new
     colony with zero message/ant/notice carryover; header shows active colony when >1 colony is configured;
     `tui/parity.rs` passes; docs updated.
8. **Task 8 — One daemon per colony on a machine (`auth_dir`/`homes`/`leaf_config`, single-colony guard, per-colony
   services)** *(daemon)*
   - *Scope:* `crates/ants-daemon/src/config.rs`, `config/host.rs`, `config/builtins.rs`, `config/ant.rs`,
     `crates/ants-operator/src/cmd/daemon.rs`, `serve.rs`, `service.rs`, `scripts/install-units.sh`, `contrib/systemd/`,
     `contrib/launchd/`, `docs/config.md`, `docs/operations.md`.
   - *Depends on:* Task 6.
   - *Acceptance:* Daemon refuses mixed-account configs at startup and reload and fails closed (keeping the previous
     config on reload) when any configured creds file is half-written or unreadable (extending the existing e2e
     half-written reload test); two daemons on one machine serve same-named ants and built-ins in two colonies on one
     shared hub without file or socket collisions; per-colony systemd/launchd unit installation and reload pass unit
     tests; docs updated.
9. **Task 9 — Host per-account JetStream cap and revocation-cap checks in `ants doctor`** *(auth/transport; parallel
   after Task 1)*
   - *Scope:* `crates/ants-daemon/src/monitoring/storage.rs`, `crates/ants-operator/src/doctor.rs`, `doctor/server.rs`,
     `doctor/credentials.rs`, `docs/operations.md`, `docs/cli.md`.
   - *Depends on:* Task 1.
   - *Acceptance:* `ants doctor` warns at `>= warn_percent` on account `max_storage`, `max_memory`, `max_streams`,
     `max_consumers`, and on `max_bytes_required: true`, checks active non-expired revocations per account (`Status::Warn`
     at `>= 6,400`, `Status::Fail` at `>= 8,000`) when `auth::holds_colony(dir)` is true, and skips `$SYS`-only checks
     cleanly in shared mode; docs updated.

### Shared-hub host tools — epic `ants-wju` (later, P3 after `ants-dgk`; Tasks 3 and 4)

Ordered after `ants-dgk` (`quang, 2026-12-10, ants-wju`; spec PR #23). Not part of `ants-dgk`:

3. **Task 3 (`ants-wju`) — Shared-hub operator CLI (`ants hub`), `origins.conf`, and `ants doctor` origin checks**
   *(auth/transport + CLI)*
   - *Scope:* `crates/ants-server/src/hub_ops/` (or `hub/`), `crates/ants-operator/src/{cli.rs,node/web.rs,doctor/web.rs}`,
     `crates/ants-server/src/cmd/hub.rs`,
     `docs/operations.md`, `docs/cli.md`, `docs/architecture.md`.
   - *Depends on:* `ants-dgk`.
   - *Acceptance:* `ants hub init/add/update/remove/list/push/upgrade` work end-to-end against real `nats-server` with
     two colonies on one hub: full message/KV/stream isolation, `ants hub upgrade` moving both colonies' account JWTs
     in one run (and flagging colonies needing a refreshed `host-spec` when exports grow), `origins.conf` accepting
     exact `https://` non-loopback origins only (refusing wildcards, `http://`, and loopback), and `doctor::web`
     following `include` inside `websocket` blocks, rejecting wildcards, and warning on non-`https://`, loopback,
     missing, or stale origins when `--hub-dir` is given; docs updated.
4. **Task 4 (`ants-wju`) — Shared-hub HTTPS revocation service (`ants hub serve-revocations`)** *(auth/transport)*
   - *Scope:* `crates/ants-server/src/{hub_ops/revocations.rs,cmd/hub.rs}`, `docs/operations.md`, `docs/auth.md`.
   - *Depends on:* `ants-dgk` and Task 3 (`ants-wju`).
   - *Acceptance:* `ants hub serve-revocations` (reusing `hyper` + `tokio-rustls` in `ants`, no new deps) verifies
     colony-signed revocation requests, enforces `revocations.len() <= 8_000` and signed account JWT `<= 900 KiB`,
     enforces `issued_at >= last_revocation_at`, keeps nonces only for the 300 s window, rejects
     expired/replayed/downgraded/bad-signature requests (`403`), oversized/malformed requests (`400`), and unknown
     accounts (`404`), pushes updated account JWTs to `nats-server`, and passes an end-to-end test proving an open
     revoked client connection on a shared hub is closed immediately; docs updated.
