# Design: the ants CLI and ants-server, over HTTP and resumable SSE

Design for epic ants-jbg (task ants-jbg.2), beside riju's spec revision (ants-jbg.1) of
[docs/spec/operations.md](../spec/operations.md#what-runs-where), [docs/spec/clients.md](../spec/clients.md) and
[docs/spec/trails.md](../spec/trails.md). It replaces the single `ants` executable with three installables: a CLI that
speaks only HTTP and server-sent events (SSE), a service, ants-server, that owns NATS, JetStream and the stores, and a
worker node, ants-node, for daemons. ants-web moves to the same API (web-2x5, mipha). Anthub does the same on its side
(hub-f6r, daruk, purah, sidon) under the conventions this document shares with it. The SQL authority behind ants-server
is [sql-storage.md](sql-storage.md) (ants-3mb); this document gives it the API, the event stream and the cursor that
design leaves to ants-jbg. Incremental synchronization (ants-vct) builds on this stream after the split and is not part
of it.

Read at main 53df6994f (v0.17.0). Research spikes by rauru-wire, rauru-daemon, rauru-cli, rauru-sense and rauru-tasks
(trail run 01a28f5a-c622).

## Rulings this design follows

- **Split after 0.17** (quang, 2026-12-16, ants-jbg): independently installable Rust CLI and service. The CLI and
  ants-web use the same authenticated HTTP operations and SSE. NATS and JetStream stay internal. Local bootstrap,
  signer, workers, MCP and upgrades are mapped apart from remote user commands. No new version number is chosen here.
- **Sync rulings** (quang, 2026-12-16, ants-vct, recorded on ants-l1m, ants-n78 and ants-fhl):
  - Resume by replay within a window that ants-zf9 benchmarks, starting at 24 h. Beyond the window the server sends
    `resync_required` and a fresh scoped snapshot.
  - Durable offline delivery never depends on the replay window.
  - Cursors are opaque and scoped: service, colony, scope, source generation and restore epoch.
  - Clients dedupe by entity and revision.
  - Authorization is rechecked on request, on replay and on delivery. Revocation closes streams and fences late
    responses.
  - Hidden web tabs pause their detailed scopes (web-os8). Presence renews every 10 s and expires after 30 s (ants-wyc).
- **SQL authority** (quang, 2026-12-16, ants-m42 D1/D3): only ants-server opens the database. The writer comes from
  the authenticated principal. Nothing is acknowledged before it commits. A cursor is `<epoch>.<log_seq>` per colony
  and domain ([sql-storage.md](sql-storage.md#domain-logs-revisions-and-cursors)).
- **Origins** (quang, 2026-12-17): https://anthubai.com is the hosted product, Web, sign-in and API origin, and
  anthubusercontent.com holds untrusted content. The gateway routes the page and API on that same origin.
- **Service split decisions** (quang, 2026-12-20, ants-jbg.1). [T1–T8](#service-split-decisions) govern the migration.
  The API protocol window is the sole compatibility exception before 1.0. ants stays independent of Anthub.
  Human signing keys stay on the device.

## What changes, in one picture

```
  ants (CLI, ants chat)  ─┐                                   ┌─ ants-web (TypeScript, browser device)
                           │ HTTPS: device-signed requests     │
                           ├─ + one SSE stream per colony ─────┤
                           ▼                                   ▼
                    ants-server serve ── keeper, API, SSE, authz, outbox, ingester ── stores (JetStream now, SQL later)
                           │  ▲
     internal plane:  NATS + JetStream (hub, leaf nodes, store and forward), never reached by a client
                           │  ▲
   ants-node daemon (ants, harnesses, MCP on loopback)   ants-server signer (account key)   Anthub (forge, T5)
```

- **Clients** (the CLI, `ants chat`, ants-web) hold device credentials and speak HTTP and SSE to ants-server only.
  They have no bus rights once the switch is done ([Migration](#migration-order)).
- **The internal plane** keeps NATS: daemons on every machine, leaf nodes with store and forward, the signer, the
  keeper's delivery, presence and status. Daemons stay bus members (T2). They also call ants-server's API for the
  stored records of each domain once that domain has cut over to SQL ([sql-storage.md](sql-storage.md#where-it-runs)).
- **MCP is unchanged.** A daemon serves each session's MCP tools on loopback or a local socket
  (docs/architecture/mcp-tools.md). An ant's tools reach the colony through its daemon, never through a client.

## Packaging

### Crates

| Crate | After the split | Depends on |
|---|---|---|
| `ants-proto` | Wire types, plus `api`: routes, request and answer types, the error codes, the event envelope and the test vectors | serde, schemars |
| `ants-client` | Sans-IO client logic, unchanged in kind. Its NATS-shaped `Transport` (connect, publish, subscribe, request) becomes `Api`: `call(HttpRequest) -> HttpAnswer` and `stream(HttpRequest) -> Events`. It still builds for wasm32 | ants-proto |
| `ants` | **The CLI**: user commands, `ants chat`, `ants login`, `ants doctor` (client half), `ants update` (itself), completions. A native `Api` over hyper and rustls, and the HTTP host of `ants chat` | ants-proto, ants-client, ants-tui, hyper, rustls |
| `ants-tui` (new) | **The chat UI**: the model, views, keys, slash commands and terminal of `ants chat`, with their tests. It reaches a colony only through its [host](#the-chat-crate-and-its-hosts). Used by `ants`, and by `ants-operator` while it has legacy user commands | ants-proto, ants-client, ratatui, ratatui-image, image, clap, tokio |
| `ants-server` (new) | **The service**: `serve` (API, SSE, authz, keeper, outbox, ingester, SQL), the signer, and the hub's operator roles | ants-proto, ants-client, ants-daemon (shared parts), async-nats, sqlx |
| `ants-node` (new) | **The worker node**: the daemon, harnesses, MCP, leaf and the machine's operator roles. No HTTP API server, no SSE engine and no SQL | ants-proto, ants-client, ants-daemon, ants-sense, ants-trail, async-nats |
| `ants-operator` (shared legacy implementation) | The node and service entry points share existing operator commands and config without depending on each other. It owns no SQL; the service itself owns the hosted signer's SQLite-backed implementation behind `ants-server --features host`. Until the legacy chat goes, it also holds that chat's bus host. | ants-proto, ants-client, ants-tui (while it has legacy user commands), ants-daemon, ants-sense, ants-trail, async-nats |
| `ants-daemon`, `ants-sense`, `ants-trail`, `ants-process` | Unchanged libraries of ants-server and ants-node | as today |

- **The dependency guard.** A test fails when `ants` (the CLI crate) depends, directly or transitively, on
  async-nats, ants-daemon, ants-sense, ants-trail, rusqlite or sqlx. ants-client's guard
  (`crates/ants-client/src/lib.rs`) is the precedent. A second guard keeps sqlx and the API server out of `ants-node`;
  neither it nor `ants-operator` may own SQLite directly. The worker's local `ants-sense` database is the only
  existing SQLite dependency; the hosted signer's database belongs to `ants-server`. A third guard covers
  [`ants-tui`](#the-chat-crate-and-its-hosts). The guards in `crates/ants/tests/dependencies.rs` share offline Cargo
  metadata filtered to Cargo's host target, so a cache containing only that target's crates suffices. The merge gate
  and `scripts/check.sh` also resolve all targets so target-specific edges remain guarded. They still follow normal
  edges and the explicit dev edges needed by the chat and real-service fixture guards.
- The CLI sends raw trail scripts to `ants-server` for checking before saving; Monty stays in the service, not in the
  CLI. The service also resends an exact signed active move order for its original admin and signing key; clients do not
  reconstruct an order to retry a missing machine.
- **Three packages**, as the joint recommendation to quang said (#colony 01a27cea): a worker node stays small and
  links nothing of the service's.
- **How it gets there.** Today's `ants` crate is split by role into `ants-server` and `ants-node`, each keeping its
  commands' names, so operators lose nothing. The new `ants` crate is written over ants-client one area at a time. 134
  files of today's CLI use async-nats directly and only 4 go through `Client` (rauru-cli), so this is a rewrite of the
  user commands, not a re-link. `ants chat` is the exception: its code moves to `ants-tui` and is not written again
  (ants-jbg.18.1). The CLI's create-on-connect of streams and buckets (`connection.rs:160`) moves to
  `ants-server init`.

### The chat crate and its hosts

The legacy chat (`crates/ants-operator/src/tui`, 43,000 lines with its tests) already keeps its model and views apart
from its connection: keys and reads change the `Model`, which returns `Action`s, and four sources (`Feed`, `Reads`,
`Exec`, `Watched`) perform them and are waited on in turn. `ants-tui` takes everything on the model's side of that line.
Each side of the split supplies a **host** for the other: `ants` over HTTP and SSE, `ants-operator` over the bus. So
both chats have the same views, keys and commands, and a change to one is a change to both.

```
  ants-tui:       terminal ⇄ Chat<H: Host> ⇄ Model, views, keys, commands
                        │ watch(Wanted), start(Request)      ▲ next() -> Update
  hosts:          HttpHost (ants): ants-client Api, SSE      BusHost (ants-operator, legacy): Feed, Reads, Exec, Watched
```

**The seam** is one trait, `Host`, with one value per colony session, used by static dispatch on one thread. The trait
and its types (`Wanted`, `Request`, `Update`, `Part`) are defined in `ants-tui`, before the model moves there, and each
host crate implements it. Nothing in it names a subject, bucket, route or scope.

- **`watch(&Wanted)`: reads.** After each change the UI says what is on screen: the open thread, ant pane, board,
  milestone, delegation tree, runs, images and the messages whose reactions show. Each call replaces the one before. The
  host decides how to keep that current: `BusHost` polls and watches as today, and `HttpHost` maps it to the stream's
  scopes and to GETs, reopening the stream only when the set of scopes changed. `Wanted` includes `Part::Views` with
  the remaining view data (cards, the open thread, tree, steps, ant panes, milestones and images); a host never takes
  the model itself. The native host maps this to its existing readers; an HTTP host can implement the same trait using
  only the shared values.
- **`start(Request)`: writes and exec.** A request is an `Action` that needs the colony: a send, answer, decision, mark,
  order, search, summary or slash command. It returns at once. Each request ends in exactly one `Update` carrying its
  outcome: the lines to show, warnings and what to read again. The host generates the idempotency key and keeps it
  across its own retries. A disconnected write fails at once (T3).
- **`next() -> Update`: the live feed and every result.** It is cancel-safe, as the UI waits on it beside the terminal.
  - Every read names the **part** it covers: the feed, one thread, one channel, one inbox, one board, one ant's pane and
    so on. It replaces that part and nothing else.
  - It also names the part's **opening**, a number the model puts in `Wanted` and changes each time it opens the part
    anew, after closing it or after `Gone`. The model drops an update of any other opening. So a read that ends late
    neither brings back a part that is gone nor fills one opened since. A stacked thread opening belongs to all pages
    showing that thread: pushing another page for it or popping one leaves its opening in force while any other page
    still shows it. Only closing the last such page, including through a nav reset, closes its opening. An accepted
    history success or failure reaches every matching page, even covered ones; only the shown page requests reactions.
    A host warning carried as a read uses the same opening; the native held log uses `Part::Views`.
  - Messages come as `Stored`, which adds to a part, or `Snapshot`, which replaces one between two sequences: from the
    first of a bounded window, else from the start, as after `resync_required`; and up to the last it covers, which is
    the scope's `watermark`, or the last message read where there is none. Later messages, heard while it was being
    read, stay. The model keeps which parts hold each message and drops it when none does. So a resync of one thread
    leaves the feed and the other threads as they were.
  - `Gone(part)` says the human may no longer read the part. The model drops what only that part held, and its view
    says so. It is never sent as an empty `Snapshot`, so a thread with no messages and a lost right do not look alike.
    `HttpHost` sends it for `scope_revoked`.
  - `Link` says connected, down since, or unreached since. A lost connection keeps the earlier of its own and any
    prior outage's start. While it is not connected the views stay and are marked stale.
  - `Ended` closes the session for good, naming why: revoked, or an upgrade needed (`426`).
  - A failed read is `Unanswered` (keep what shows, the host retries) or `Failed(text)`. No NATS or HTTP error type
    crosses the seam.
- **Each message counts once.** What the model derives from messages is a function of the set held by the parts below,
  in sequence order. How often, in what order and through which part they came makes no difference.

  | Derived | From the messages held by |
  |---|---|
  | Thread list and summaries, inbox and other facts of a thread, DMs | the feed; for the facts, also ends with no reply from any part |
  | A channel's posts, reply counts, activity and unread count | the feed and the channel |
  | A thread's page | any part, those on that thread |
  | Delegation tree, tool calls | any part |

  - **Identity.** A stored message is known by its log sequence. Entries read from timeline records are not, as one
    record can hold several calls: a tool call is known by its ant, prompt message and call id, an end with no reply by
    its ant and prompt message, and a rejected request by its ant and request id, as in `Timelines` today. The latest
    record telling of one wins, and gives it its sequence. A call heard ended live stays ended.
  - **A part comes to hold a message.** Each row that part feeds counts the message if it did not already, exactly once.
    So a message first read with a thread enters the thread list, inbox facts and DMs when the feed first holds it, and
    its channel's posts, replies and activity when the feed or the channel first does. A row the part does not feed, or
    that counts the message already, does not change. A repeat with the same sequence is not counted again, but its
    content replaces what the part held, as a sealed message may open on a later read.
  - **A part drops a message.** It leaves a row when none of the parts feeding that row holds it any more. A snapshot is
    applied as the difference from what its part held.
  - Marking an open thread read follows from the first arrival in the feed of a message to the human, also when another
    part held it before, and never from another part or a repeat.
  - Closing a page is not `Gone`: the tree and the tool calls keep what it told them, as today, until a `Gone` names
    that thread or its channel.
  - A message newer than the rest is added in place, as today. An older one or a removal recomputes its thread's or
    channel's state. Facts from any part are batched by touched thread in sequence order: new rows fold in place, an
    older one refolds its thread once, and repeats or unchanged snapshots do not fold again. Feed message removals
    replace the live list and DMs once per touched thread from messages only; a snapshot that also adds a row for that
    thread does not fold it again into either, but still updates the page and marks an open inbox thread once. A
    timeline-only removal rebuilds neither.
    Tool, rejected and ended timeline rows reach their timelines but not facts, while an end with no reply reaches
    both. Bulk readers batch their rows too. `HttpHost` needs that, as it fills the feed's window backwards with
    `GET …/messages?before=`.
  - `BusHost` sends the feed as `Stored` and a thread's history as that thread's `Snapshot`, so loading a history
    changes no list or count, as today. One thing does change: today an old end with no reply, read with a history, can
    move back an ant's last answer and so bring back an item already answered. In sequence order it cannot.
- **Home.** `HttpHost` passes on the server's `Home` once `Home::available_count` has checked its evidence
  ([Home](#home)), and the UI takes the items, their order and the count from it. `BusHost` sends none, and the UI
  derives home with `ants_client::home` as today. That branch goes with the legacy chat.

**Who owns what else:**

| Concern | Owner |
|---|---|
| Raw mode, screen, mouse, paste, focus, bell and notifications, tab title, clipboard, links, image drawing | ants-tui |
| Editor, pager, suspend, opening a file with the system's viewer | ants-tui |
| Reading files to attach, writing saved ones | ants-tui, which passes and receives plain bytes |
| Chat state, bar history and drafts on disk | ants-tui, in the directory the host names, in today's files and format |
| Removing terminal control characters from others' text | ants-tui, at drawing, whatever the host sent |
| Config file, colony profiles, `[cli]` options | host, which passes the options and the colonies' names |
| Credentials, signing, sealing and opening sealed content, checking `on_behalf_of` claims | host. No seed or key crosses the seam |
| Connecting, retry, backoff, cursors, dedupe by revision, presence | host |
| Switching colony | ants-tui ends the session with the name chosen; the host opens the next one or says why not |

Local I/O is in `ants-tui` because it is the same whichever host runs; in the hosts it would be written twice.

**Where shared code goes.** What the views need from `ants-operator` or `ants-daemon` moves down once, and its old users
import it from there:

- a wire type goes to `ants-proto`: `links::Passed` moves there, and `caps::Spent` gives way to `api::Spent`. So does
  the one reading of times (`when::parse`), beside `duration`, over any zone: named zones stay in ants-sense with their
  time zone database, and the machine's local clock is ants-tui's. The queue's `Waiting` moves there as well;
- what any client derives or does alike (thread summaries and markings, the search filter, tool request states and
  updates, reactions, spend totals, where a waiting message stands, attachment ids with `files::distinct`) goes to
  `ants-client`, still free of I/O and building for wasm32 (One logic). `distinct` hashes with sha2 there instead of
  ring, for the same ids;
- terminal text, live view state and the clap types of the slash commands (`TaskCommand`, `BoardCommand`,
  `MilestoneCommand` and the like), with their value parsers, go to `ants-tui`. `ants-operator`'s CLI parses with the
  same types, and the independent CLI should too as its commands are ported (ants-jbg.19);
- the other types a request carries (channel and team changes, forward sources, moves) go with it to
  `ants-tui`, with their pure methods. Their methods that read or write the bus become functions of `ants-operator`.

The rest is not moved. The host turns the config's `Notify` and `Profiles` into the chat's own options and list of
colonies, and setting values into text (`config::edit`). The parity test gets the MCP tools' names (`mcp::own_names`)
from the host crate running it. Of the operator's progress module only `Status` and `Stand` move, not its log writer.

Besides `Exec` and `Reads`, 18 modules of the chat mix state with bus reads: acts, ant, attach, cards, cards/followed,
catchup, credentials, faces, held, images, mcp, memories, people, search, settings, status, steps and tree/io. In each,
the state, what it asks and what it was answered move; the fetching stays in `ants-operator` behind `BusHost`.

Running a command stays with the host. `ants dash` (until ants-oki removes it) and the legacy `ants status` take the
live state, home and styles they share with the chat from `ants-tui`.

**The guard** is a test beside the two above, in `crates/ants/tests/dependencies.rs`:

- Of the workspace's crates, `ants-tui` reaches exactly `ants-proto` and `ants-client`, directly or transitively. An
  allowlist, so a new crate is refused until someone decides. It rules out ants-daemon, ants-sense, ants-trail,
  ants-operator, ants-node, ants-server, ants-process, ants-native and ants-device.
- It reaches none of async-nats, rusqlite, libsqlite3-sys, sqlx, hyper, reqwest, rustls or tokio-rustls, directly or
  transitively, and has no direct dependency on nkeys.
- Both hold for its dev-dependencies too, so its tests run on a scripted host with no server. The guard therefore
  follows `ants-tui`'s own dev edges, which the two guards above leave out.
- The tests both hosts must pass are in `ants-tui` under a `test-support` feature that adds no dependency, as in
  ants-sense. `ants` and `ants-operator` turn it on in their dev-dependencies and run them on their own host.
  `ants-tui` never depends on a host, not even for tests.
- `ants` must reach `ants-tui`. Its own guard is unchanged and now covers `ants-tui`'s closure as well. It still leaves
  out dev edges, so `ants` keeps ants-daemon as a dev-dependency for the parity test.
- `ants-operator` reaches it only while legacy user commands remain there: the chat, `ants dash`, `ants status`, and
  those parsing with its clap types. The pull request removing the last of them drops the dependency, and from then on
  the guard refuses `ants-tui` to `ants-operator`, `ants-node` and `ants-server`.

#### What the HTTP host still lacks

The legacy chat read these from the bus, and no public route or scope served them on 2026-12-23. The prerequisites
listed below now provide the contracts; each blocked the slice named (of [item 10](#work-breakdown)) on its task.

| The chat shows or does | Contract to add | Slice | Task |
|---|---|---|---|
| Live titles and TL;DRs | `thread-states:<human>` also carries them, TL;DRs only for roles that may read them. They do not recompute Home | 4 | ants-l86 |
| Reactions, live and on any message the human reads | `GET …/reactions?message=ID…`. `POST …/reactions` takes a human's on any message it may read, not by the ant's rule. Ephemeral scope `reactions`: the client reads the shown messages again on each open | 4 | ants-l86 |
| Who passed a thread's link on (delegation tree) | `GET …/threads/{t}/links`, read again when a message of the tree arrives | 4 | ants-l86 |
| Trail runs and steps on a thread | `GET …/threads/{t}/trail-runs`, computed with ants-client's `trails::read_on`, read again when `trail-runs` or a step's status tells of one | 4 | ants-90y |
| This device's own presence, which holds back pushes the chat already shows | `following=inbox` and `following=approvals` on the events request: ants-server keeps the device's `Presence` while any of its streams follows it; each selector may occur once | 4 | ants-v5oy |
| Humans already online | Opening `presence` first sends each presence held, then live puts. It stays ephemeral, with no `id` | 5 | ants-v5oy |
| The messages waiting for an ant, and which can be withdrawn | `GET …/ants/{name}/queue`, [below](#an-ants-queue). Withdrawing works over `POST …/queue` | 5 | ants-bch |
| Channel posts read | `GET`/`PUT …/channel-marks/{human}` (`If-Match` on `PUT`), and the scope `read-marks:<human>` with the inbox marker as well | 5 | ants-l86 |
| The humans | `GET …/humans` and the scope `humans`: `HumanEntry` only, never the grants and consents of the same bucket | 5 | ants-bch |
| Ants' avatars and moved marks | `GET …/identities` and the scope `identities` (`AntIdentity`) | 5 | ants-bch |
| Moves in progress | `GET …/moves` (public listing: ants-0et), and `admin:<machine>` also carries that machine's moves | 5 | ants-bch |
| When a schedule last fired | In the answer to the `ReadSchedules` admin order, which already lists them over HTTP | 5 | ants-bch |
| Where credentials needing the account key are approved | `GET …/machines` names the machine holding it | 6 | ants-bch |

Spend needs no new route. The thread panel, the tree and the cards read `GET …/spend?thread=T` for the threads on
screen only, again when one of them gets a message, and the day's total is `GET …/spend?days=1`. Status and trail-run
progress events exist. A gap found later gets its own task and blocks the slice that needs it in the same way.

##### An ant's queue

Neither queue route of today gives what the ant pane shows. `GET …/queue/{holder}` lists tasks. `POST …/queue` with a
`QueueRequest` passes on the first daemon's raw `QueueReply`: only what that daemon holds and where its consumers stand.

- `GET …/ants/{name}/queue` answers what `ants queue` computes today, with the same code (ants-daemon's
  `delivery::queue`): it asks every daemon of the ant, takes the furthest consumer positions, adds the messages awaiting
  redelivery and up to 100 not delivered yet, and reads each one's mark in `ants_attempts`.
- The answer is either `read`, with `waiting` (`Waiting` as `ants queue --json` prints it: `running`, `ahead`,
  `delivered`, `redelivery`, `retry`, `held`, `started`, `withdrawn_by`, `withdrawn_for`) and `more`, how many wait
  unlisted; or `unanswered`, when no daemon of the ant answered within 5 s. Both are 200, so an ant that is away, an
  empty queue and a failing service (`503`) do not look alike.
- For the human and admin roles, as `ants queue` is for humans only. It has no scope: the pane reads it on opening, on
  `R` and every 10 s, as today.
- `POST …/queue` stays as it is. The independent `ants queue` takes this route too (ants-jbg.19).

### Binaries and commands

| Installable | Binaries | Commands |
|---|---|---|
| **CLI** (Linux, macOS, Windows) | `ants` | ask, reply, inbox, thread, post, notes, react, answer, questions, tools, dead, queue, cancel, withdraw, channel, team, task, board, milestone, trail, digest, attachment, remind, notify, assistant, status, watch, spend, dash (unless ants-oki removes it first), `ants ant` (reads and admin orders), machines, colony (profiles and settings), login, renew (own device), keys (own seeds), doctor (client), update (self), completions, chat |
| **Service** (Linux, macOS) | `ants-server`, `ants-node`, `nats-server`, and the `ants` CLI | serve, signer, keeper (ants-292.6), init, setup, auth, enroll, bridge, webhook, channel serve, db (sql-storage), doctor (service), update |
| **Node** (Linux, macOS) | `ants-node`, `nats-server`, and the `ants` CLI | daemon, harness, subprocess, mcp, add, retire, leaf, hook, keys, setup, doctor (machine), update |

- `ants-server` and `ants-node` keep today's flag and config names: `--nats`, `--creds` and `--js-domain` for their
  bus roles, and `~/.ants/config.toml`. The CLI drops all three. It takes `--server URL`, `--creds` (the device's
  credentials file, as now) and `--colony`. `[cli] server` and the colony profiles in `~/.config/ants/colonies/NAME/`
  hold them. The service's global bus options also work between `channel` and `serve`; only `ants-server` exposes
  `channel serve`, and `ants-node` refuses it regardless of where those options appear.
- A CLI-only machine has no `nats-server`, no daemon and no sense data. Windows stays CLI-only.

### Install, paths and restart

- **Release.** One tag builds three archive sets, with digests and build provenance as today:
  - `ants-cli-<version>-<target>` (the `ants` binary, README, LICENSE) for all four targets of release.yml, Windows
    included;
  - `ants-node-<version>-<target>` (`ants-node`, `ants` and the pinned `nats-server`) and
    `ants-server-<version>-<target>` (the same plus `ants-server`), for Linux x86_64 and arm64 and macOS arm64. The
    Windows service archive goes away.

  release.yml builds `-p ants` (the CLI) on every target, and `-p ants-node` and `-p ants-server` on the three service
  targets, in place of today's single `-p ants` with nats-server. The release notes stay as they are.
- **CLI install.** Unpack `ants` onto PATH. Then `ants login --server URL` pairs the device: it makes the NKey and the
  encryption key and registers them over HTTP ([Devices](#devices-and-registration)). It needs no bootstrap
  credentials and no bus. `ants update` replaces only `ants`, checked against the published digest.
- **Service install.** Unpack onto PATH or `~/.ants/bin`. `ants-server setup` does what `ants setup` does today: NATS,
  config, units, completions and a health check. It also installs the `ants.server` launchd job or
  `ants-server.service` systemd user unit, which runs `ants-server serve`.
  - `ants.signer` and the hub's other service units run `ants-server <role>`. `ants.daemon` and the machine's units
    run `ants-node <role>`, which a worker machine installs alone, with `ants-node setup`.
  - `ants-server setup` writes `[server] colony` from the local account key in the config's top-level `auth_dir`,
    relative to the config file, else `~/.config/ants/auth`. An explicit `auth_dir` without a key never falls back
    to the default. Without a key or an explicit `[server] colony`/`colonies`, it does not install or start the HTTP unit.
  - `ants-server update` and `ants-node update` replace their archive's binaries and `nats-server` together.
    The bundled NATS is verified by the archive digest and reports its own version; an installed updater can install
    another release's NATS pin, including for rollback. An equal or newer installed NATS is kept.
  - The exit-75 upgrade check and its drain are unchanged.
- **Listening.** `ants-server serve` listens on `[server] listen` (default `127.0.0.1:8425`, beside the bridge's
  8423 and the webhook's 8424). It serves TLS itself with `[server] tls_cert` and `tls_key`, or plain HTTP on loopback behind the reverse
  proxy that docs/transport.md already describes (`/v1/*` to it). No client needs an inbound port on a worker machine.
- **Restart.** `launchctl kickstart -k gui/$UID/ants.server` or `systemctl --user restart ants-server`. Clients
  reconnect and resume from their cursors. Every installed service starts again after any exit, as today. The service
  unit runs `ants-server serve`; `ants-server setup` also requires the companion `ants-node` for its daemon and for
  the closing trail-worker check when its config lists ants, including `--no-services`. The CLI
  updater never downloads NATS or restarts services; node and service updates check the bundled NATS version.
- **One-time move from v0.17.0.** Stop the old single-binary services before unpacking: the split `ants` is CLI-only
  and cannot run old units. Setup leaves an existing unit whose program differs untouched and names the switch
  command; the source-only `scripts/install-units.sh` rewrites every role, daemon to `ants-node`, signer/channels/
  webhook/bridge to `ants-server`. Start the hub first; rollback restores the old binary and units from the old
  source tag, with compatible state. [Operations](../operations.md#moving-from-v0170s-single-binary) gives the order.
- **Documented and verified** in docs/operations.md (install, units, restart, upgrade order and rollback), checked by
  the install tests in [Verification](#verification). `scripts/test-release-packaging.py` checks archive contents
  for all targets and the standalone API artifacts; the Release workflow also checks the published digest listing.

## The contract

### Source of truth and generated clients

- **The source is Rust.** `ants_proto::api` holds every route (method, path, auth class, request and answer types,
  error codes, the scopes it touches), with `schemars` on each wire type. A test renders `api/openapi.json`
  (OpenAPI 3.1, JSON Schema 2020-12) and fails when the checked-in file differs. The 248 insta wire snapshots stay
  the byte-level contract of each type.
- **Request bodies reuse today's types** wherever one exists: `Envelope`, `TaskRequest`, `TaskReadRequest`,
  `AdminOrder` with its `AdminProof`, `ChannelAdminRequest`, `TeamAdminRequest`, `TrailRequest`, `SaveTrailRequest`,
  `ReactionsRequest`, `QueueRequest`, `MemoriesRequest`, native `LoginRequest` and `RenewRequest`. Sender fields
  (`from`, `by`, `ant`) must equal the authenticated principal, or the request is refused with `not_yours`.
- **Published with each release:** `api/openapi.json`, `api/vectors/` (request-signing vectors, cursor codec vectors
  for ants-server's own tests, SSE transcripts of reconnect, resync and revocation), and the ants-server binaries that
  ants-web's contract tests run.
- **Events in the document.** OpenAPI 3.1 does not describe SSE, so `openapi.json` carries the stream's events as
  named schemas: `Snapshot`, `Change`, `ResyncRequired` and `Revoked`, with `Change.body` and snapshot entities
  discriminated by `kind`, one body schema per kind. The `/events` route lists, under `x-ants-scopes`, each scope and
  the kinds it carries. `info` carries `x-ants-protocol: N`, so a generated client knows its own protocol.
- **TypeScript.** ants-web generates its types from the `openapi.json` of the ants release tag it pins, never from a
  checkout, which keeps the spec's pin rule. Its contract tests run against that release's ants-server and replay the
  signing vectors and the SSE transcripts. Cursors are opaque, so Web never decodes them and does not replay the
  cursor codec. Following quang's direction on web-2x5, Web writes native TypeScript clients, not WASM bindings of
  ants-client. What the page would otherwise derive with ants-client's logic, home above all, is computed by
  ants-server ([Home](#home)). The CLI and service check their results against the same fixtures (T6).
- **Rust.** The CLI calls ants-client, which builds each `HttpRequest` from `ants_proto::api`, so the CLI cannot
  drift from the document the test renders.

### Routes

All routes are under `/v1`. `{c}` is the colony's id, the bus account's public key, as in the accounts API. Local
installs serve exactly one colony and hosted ones many, on the same paths. The OpenAPI document is authoritative; this
table is the shape.

| Area | Routes |
|---|---|
| Service | `GET /v1/version` (unsigned, never refused) · `GET /v1/colonies/{c}/session` (principal, role, capabilities, server time) · `GET /v1/colonies/{c}/health` |
| Events | `GET /v1/colonies/{c}/events?stream=…&scope=…` (SSE, [below](#events-sse)) |
| Hosted directory | `GET /v1/host/directory/events?stream=…` (signed snapshot and resumable SSE for a [directory reader](#hosted-directory)) |
| Messaging | `POST …/messages` (ask, reply, post, notes, answer: an `Envelope`) · `GET …/messages/{id}` · `GET …/threads/{t}/messages?after=&limit=` · `GET …/inbox` · `GET`/`PUT …/read-marks/{name}` (`If-Match: rev` on `PUT`) · `POST …/reactions` · `POST …/attachments`, `GET …/attachments/{id}` · `POST …/tool-requests/{id}/decision` · `GET`/`PUT …/thread-states/{human}/…` (reminders, snoozes, marks, done) · `DELETE …/thread-states/{human}/done?thread=…` (explicit undo; repeated deletion is a no-op) · `GET …/home/{human}` ([Home](#home)) · `POST …/dead/{id}/replay`, `…/drop` · `POST …/queue` (cancel, withdraw) · `GET`/`POST …/channels` and `GET`/`PUT`/`DELETE …/channels/{name}` (human/admin/server directory writes) · `POST …/channels/{name}/admin` (forwarded ant-owned changes and assistant description changes for their human) |
| Tasks | `POST …/tasks/requests` (`TaskRequest`: create, change, blocker ops, milestone and focus ops) · `GET …/tasks/{id}` · `GET …/boards`, `…/boards/{b}`, `…/boards/{b}/tasks?cursor=`, `…/boards/{b}/questions?cursor=` (open questions across the board's task threads) · `GET …/queue/{holder}` · `GET …/tasks/{id}/why` · `GET …/review-blockers?board=&task=` ([below](#missing-review-evidence)) |
| Jobs (planned, [jobs.md](jobs.md#surfaces)) | `GET`, `POST …/jobs` · `GET …/jobs/{id}` · `POST …/jobs/{id}/cancel` · `GET …/jobs/{id}/log` and a human's `POST …/jobs` (forwarded to the job's daemon) · `GET …/runners` |
| Milestones | `GET …/milestones` · `GET …/milestones/{id}?cursor=` · `POST …/milestones/removal-preview`. Each answer is one keeper snapshot at one `log_seq`, as `TaskReadReply` is today |
| Trails | `GET …/trails`, `GET`/`PUT`/`DELETE …/trails/{name}`, `GET …/trails/{name}/tips?key=&all=&cursor=` (ranked, live by default), `GET …/trails/{name}/ratings`, `POST …/trails/{name}/tips/{id}/retire` · `GET …/trail-map`, `POST …/trail-map/edges`, `PUT …/trail-map/edges/{id}`, `PUT …/trail-map/places/{place}` (plus `/pin`, `/ban`, `/unpin`, `/retire`, `/restore` POST aliases) · `GET …/threads/{t}/trail-runs`, `GET …/trail-runs`, `GET …/trail-runs/{id}` · `POST …/trail-runs` (start) · `POST …/trail-runs/{id}/stop`, `…/resume`, `…/credit`, `…/rate` |
| Colony | `GET …/ants`, `…/ants/{name}`, `…/moves`, `…/ants/moves` (active moves, human/admin) · `GET`, `PUT …/ants/{name}/avatar` (public identity; human/admin writes) · `GET …/ants/{name}/memories` (forwarded to the ant's daemon) · `GET …/ants/{name}/queue` ([its answer](#an-ants-queue)) · `GET …/humans`, `…/humans/{name}` · `GET …/identities` · `GET`, `POST …/teams` (`TeamAdminRequest`: owner changes and repair) · `GET`, `POST …/teams/repair` (preview and the same typed repair operation) · `GET …/machines` · `GET`, `PUT …/settings` |
| Assistant and spend | `GET`, `PUT …/humans/{human}/assistant` (`AssistantGrant`) · `GET …/assistants/{human}` (`AssistantStanding`) · `GET`, `PUT …/humans/{human}/assistant/pre-allow` (`PreAllow`) and `…/assistant/confirmations` (`Confirmations`) · `GET …/humans/{human}/assistant/held` (`AssistantHeld`) · `GET …/spend` and `…/spend/{ant}` (`SpendPage`). Grants, pre-allow and confirmations are readable by human, admin, Web, ant and assistant credentials; only human/admin devices write their own rows. Held acts are human/admin plus the designated assistant of that human only; spend is human/admin and designated assistants. |
| Admin | `POST …/admin-orders` (`AdminOrder` with the admin's `AdminProof`) · `GET …/admin-orders/{id}` · `GET …/ants/{name}/orders` (`AdminOrderPage`) · `POST …/revocations` (signer and `server` roles) · `POST …/forge/events` and `PUT …/forge/state/{key}` (forge role, stage 7) |
| Devices | `POST …/registrations`, `GET …/registrations/{id}` (unsigned, rate-limited) · `POST …/registrations/{id}/redeem` (new web key proof) · `GET …/registrations?state=pending` and `POST …/registrations/{id}/decision` (device-signed: [Approval](#devices-and-registration)) · `POST …/renewals` · `GET …/device-keys?human=` · `PUT …/device-keys/{human}/{device}` |

- **Admin orders stay end to end.** The admin's device signs the `AdminProof`. ants-server only relays the order to
  `ants.admin.<machine>.<ant>`, and the machine verifies the proof as it does today. D5 is unaffected.
- **Writes before cutover.** Until a domain cuts over to SQL, ants-server performs its writes on the bus. It publishes
  the `Envelope` to the inbox subject, or sends the `TaskRequest` to the keeper, whose writer is the authenticated
  principal. ants-server holds `server` credentials whose subject rights cover every sender. Daemons and the keeper
  keep trusting the subject token, now vouched for by ants-server, as for the messenger today. A 2xx answer means the
  JetStream ack has arrived, or the SQL commit after cutover: sent still means stored.
- **Idempotency.** Every mutating request carries `Idempotency-Key`, the record's permanent id (the envelope's UUIDv7,
  the task request id, the order id). A repeat with the same bytes gets the first answer. A repeat with other bytes
  gets `409 idempotency_conflict`. This is sql-storage's invariant 8 at the edge.
- **Pages.** Lists page with an opaque `cursor` and `limit`, and answer `next_cursor`. A read of one entity answers its
  `rev` as `ETag`. A compare-and-set write takes `If-Match`.

#### Missing-review evidence

`GET …/review-blockers` (ants-13t) carries the keeper's `review_blockers` read, so a client shows missing first
approvals on a task and a board without the bus. The independent `ants` commands below take it up with the other
remaining user commands (ants-jbg.19).

- **One route, two optional selectors.** It maps one to one onto `TaskReadOp::ReviewBlockers`: `task` for
  `ants task show` and `why`, `board` for `ants board show`, neither for `ants board blockers`. Routes under
  `…/tasks/{id}` and `…/boards/{b}` would need a third for every board.
- **The answer is `TaskReadReply`, unpaged,** as for `why`: one keeper reading, at most one entry per task. Paging a
  list that changes between pages could skip a blocker. A denial stays in the reply, naming what was not found.
- **Same rights as `why`.** Roles, row rule and capability are those of the other task reads, and the service's
  revocation and role fences apply to the pending answer. An entry holds the task, episode, pull request, head,
  verified time, status, cause and next safe action. The keeper's record, receipts and dispatch inputs stay private.
- **No `ETag`, no scope.** The evidence lives beside the task log and its elapsed time grows without a write, so
  neither could be honest. Clients read it again when they show it.
- **Unknown is never empty.** Evidence that cannot be read answers `503`, and a board or task the keeper does not hold
  is denied, on the bus too.
- **`result_stacks` gets no route.** Only a daemon asks it.

### Authentication

The [host directory](#hosted-directory) uses a service signature. Version discovery and registration creation
and polling are unsigned. [Web redemption](#devices-and-registration) proves possession of the pending key.
Other colony requests use the accounts API signature scheme with a separate domain separator (docs/design/accounts.md).

```
Authorization: Ants-Device <user JWT>
X-Ants-Timestamp: <RFC 3339 UTC, within ±120 s>
X-Ants-Nonce: <UUIDv4, refused when repeated within 240 s>
X-Ants-Signature: <base64url-nopad Ed25519 signature by the JWT's subject>

signed bytes: "ants-api-req-v1\n" METHOD "\n" PATH_AND_QUERY "\n" hex(sha256(body)) "\n" TIMESTAMP "\n" NONCE
```

- **Colony verification.** ants-server checks the JWT chain to the colony account, its expiry and the user
  key, device and name against the revocations. It takes the principal (kind, name, device, role tags) from the JWT
  only. The device key never leaves the device, the browser's included (clients.md, "Its key stays in the browser").
  No bearer token or session is issued, so revocation applies at the next request.
- **Colony selection.** The JWT issuer selects the colony on colony routes. A path naming another colony
  answers `404 not_found`, as an unknown colony does, so a colony's existence never leaks across tenants.
- **Streams.** An SSE request is signed like any other, so browsers open it with `fetch` streaming, since
  `EventSource` cannot set headers. A stream ends after at most 1 h and the client reopens it from its cursor, which
  re-authenticates it (and picks up renewed credentials).
- **Clock skew** answers `401 clock_skew` with the server's time, which the client adopts for its next attempt, as
  the accounts client does.
- **The signed path is the API's own.** `PATH_AND_QUERY` starts at `/v1/`, without any prefix a gateway mounts the API
  under. A client with a base URL such as `https://gateway/ants`, an API origin apart from the page's, signs `/v1/…` and
  sends `/ants/v1/…`. The shared hosted origin has [no prefix](#the-shared-hosted-origin). A gateway may strip its
  prefix and must not otherwise change the path or the query bytes. ants-server verifies over the path and query as it
  receives them.
- **The canonical query** is the parameters in the order sent, each `name=value`, joined by `&`. Names and values are
  percent-encoded except for the unreserved characters `A-Z a-z 0-9 - . _ ~`, with uppercase hex. So `scope=task:a-1`
  is sent and signed as `scope=task%3Aa-1`, and repeated `scope=` parameters keep their order. A request whose query is
  not in canonical form answers `400 invalid_request`. The vectors include an SSE open with a `stream` id and several
  scopes, and a request with an empty body (signed with `sha256("")`).

### Hosted directory

Hosted ants-server exposes one read-only stream per registered service on `GET /v1/host/directory/events?stream=ID`.
An open without a cursor starts with a snapshot. The same connection carries subsequent changes. The route has no colony
or caller-selected scopes. It replaces the external reader connection in [accounts.md](accounts.md) at stage 7.
The accounts publisher and its internal readers can keep using the accounts bus.

- **Bootstrap.** Provision the service independently with its host-issued `directory-reader` credentials and pinned
  accounts record-signing keys. Use `Authorization: Ants-Directory <reader JWT>` and the request signature above
  with the reader's key. Verify the host accounts issuer, expiry, signature, timestamp and nonce. Resolve the
  reader key to an active host registration and its `service_id`. No colony JWT is needed. Reject colony credentials
  here and reader credentials on colony routes, even when the service operates in that colony.
- **Visibility.** The host serves signed handle, membership and colony records, including terminal states, and
  ordered lifecycle events. Filter both `ServiceCreds` records and `ServiceCredsIssued` events to the authenticated
  `service_id` on every snapshot part, replay and live delivery. Enforce this at the server even when reading a
  shared log. Recheck the registration before writing each part or event. Revoking or replacing the reader key
  fences pending output and closes the old stream.
- **One durable host log.** The accounts publisher retains the directory rows of its transactional
  `accounts.db` outbox as the change log. Each signed KV update (handle, colony, membership or service credential)
  and each ordered lifecycle event gets its own immutable outbox id. Include KV-only changes. In the same transaction
  update the latest signed value and id per bucket and key, including terminal records, and the durable log head.
  On personal signup enqueue the handle, colony entry and initial membership before `ColonyCreated`, then
  the credential and `ServiceCredsIssued`. Preserve lifecycle order on both transports. Retries reuse the rows.
  A bus acknowledgement alone cannot prune the replay window. Retain the head, current values and a replay floor
  across pruning. Seed current values from verified directory state under a writer fence before the first open.
- **Snapshot and tail.** The publisher supplies hosted ants-server with a consistent read of current values and
  the head in one transaction, then rows strictly after that head in id order. Use the same log for replay and
  live delivery. The [SSE envelope](#events) has fixed scope `accounts-directory`. Its watermark, `host_position`
  and change `rev` use outbox ids, independent of the narrower `ANTS_ACCOUNTS` stream sequence. Only the final
  snapshot part and subsequent changes carry a cursor. Filtered ids need not be consecutive.
- **Resume.** Bind the [cursor](#cursors) to a distinct host namespace, host identity in place of colony,
  registered service, reader identity, log generation, epoch and `host_position`. Reject foreign host, service
  and colony cursors. Resume via `Last-Event-ID`. A position below the retained floor, a missing log range or a
  changed generation or epoch requires `resync_required` and a replacement snapshot.
- **Ordering by destination.** Verify the original signed bytes against pinned keys. The publisher keeps its
  shared counters. Within each host and service, the reader compares signed `seq` separately for colony state
  and membership by bus key, handle by person id and credentials by bus key ([accounts.md](accounts.md)).
  A KV record and its corresponding event update the same destination. Apply a strictly newer value there.
  Equal sequences on different destinations remain eligible. Replace membership as a set, retaining its mark
  even when empty. Commit row effects, marks and cursor together. A duplicate can advance the cursor.
- **Replacement snapshots.** Stage a complete set in any part order with fresh per-destination marks. A persisted
  equal value still belongs in the replacement. Install the verified set, marks and watermark atomically on the
  last part, then reconcile activation. A partial scan cannot delete a row or authorize access. Retain terminal
  fences across replacement and restart. Deleted or departed bus keys cannot reactivate or accept membership
  or credentials, and deleted people cannot rebind or reappear in memberships, even at higher sequences.
- **Activation and rotation.** Verify each forge JWT against the named colony
  and the service's local forge public key. Use it for that colony's calls and revocation stream. On reissue,
  replace the credential and reconnect that colony without interrupting the host stream. A replacement reader
  identity starts with a fresh snapshot. No private key travels through the directory.

### The shared hosted origin

On `https://anthubai.com` the gateway serves the Ants API at the root, `https://anthubai.com/v1/…`, with no prefix
(agreed with Anthub, 2026-12-24, ants-j1l). The first path segment there is otherwise a page route or a namespace, so
`/ants/v1` would also be the repository `v1` of a namespace `ants`.

- **Routing.** `/v1` is ants-server's and `/api` is Anthub's. The gateway matches the whole segment, `/v1` and
  `/v1/…`, never the string prefix, which would also take the namespaces `v10` and `v1-team`.
- **The name `v1`** is closed to new handles, colonies and teams (`CLAIM_RESERVED_NAMES`,
  [accounts.md](accounts.md)). The accounts service is the only gate on it: Anthub accepts `v1` from the directory, as
  the name of an existing owner.
- **The accounts service stays on its own origin**, `https://accounts.<domain>`. It serves `/v1/colonies/{c}/…` too, so
  it is never mounted at the shared origin's `/v1/`.
- **A site entry** on this origin gives `ants.url` as the origin alone. ants-web refuses one with a prefix
  there, and one equal to the accounts origin.

### Browsers: CORS and HTTP/2

The hosted page calls the API on `https://anthubai.com` through the gateway. These calls, including SSE opens,
need no CORS preflight. The host-only cookie at `/` helps the host choose the dashboard or marketing page.
It grants no access. The API ignores it and checks the same signatures and permissions with or without it.
Shared caches must never store private responses.

When the page and service have different origins, each signed call needs CORS preflight unless already cached.

- `[server] allowed_origins` lists the page origins exactly, and is never `*`. `ants doctor` (client half, through
  `…/health`) and `ants-server doctor` check it, taking over the hub WebSocket's `allowed_origins` check, which goes at
  stage 5.
- Cross-origin requests omit cookies. Responses to allowed origins carry `Vary: Origin` and omit
  `Access-Control-Allow-Credentials`. The CORS headers include
  - `Access-Control-Allow-Headers: Authorization, Content-Type, X-Ants-Timestamp, X-Ants-Nonce, X-Ants-Signature,
    Idempotency-Key, If-Match, Last-Event-ID, Ants-Protocol, Ants-Version`;
  - `Access-Control-Allow-Methods: GET, POST, PUT, DELETE`, since PUT and DELETE are not CORS-safelisted;
  - `Access-Control-Expose-Headers: ETag, Ants-Version, Ants-Protocol, Retry-After`;
  - `Access-Control-Max-Age: 600`, so a reconnect does not cost an extra round trip each time.
- **HTTP/2 or later on the browser-facing hop**, from ants-server's own TLS (ALPN `h2`) or from the reverse proxy in
  front of it. A tab holds an ants stream and an Anthub stream per active colony, plus Anthub's log streams, which
  HTTP/1.1's six connections per origin cannot carry. `ants-server doctor` warns when the configured TLS offers no
  `h2`.

### Authorization

- **Roles, not subjects.** Over HTTP the authority is a policy table in `ants_proto::api`: for each route, the roles
  that may call it, and the row rule (`self`, `human`, `host`, `keeper`, `server`) of
  [sql-storage.md](sql-storage.md#writer-rules). The roles are those of today's credentials: human, admin, web,
  assistant-of, ant, webhook, observer, forge, keeper, host and the host-only directory reader.
  The JWT's NATS allow lists stop being the authority for clients.
- **Today's scopes, made explicit.** A test checks that each role may call a route exactly when its permissions-v5
  rights allow the bus operation the route replaces (`Permissions::for_web` and the rest). Humans keep reading the
  whole colony, ants what their stores grant, and web devices the read set of docs/auth.md's web table. This design
  adds no per-human filter, and keeps today's filters of restricted task text (ants-7mc). Board visibility, which
  milestones.md §5.2 leaves out of v1, would be enforced here later.
- **Capabilities.** `GET …/session` creates no session. It returns capabilities (`tasks_read`, `trails_read`,
  `taskread`, `home_read`, `teams_write` and the rest). ants-client uses these instead of JWT allow lists. Web and
  bootstrap credentials of another permissions version are still never refused (clients.md). Other kinds must carry
  the current version.
- **Rechecked three times.**
  - On request: the route's policy, then the row rule inside the transaction.
  - On replay: each event read from a log is filtered by the principal's rights as of that read.
  - On delivery: each live event is checked against the principal's current rights before it is written.
- **Revocation fences.**
  - ants-server keeps a per-colony **authz epoch**. It rises with every revocation, device removal or role change it
    records, in the colony's commit order: the same fence row after the directories cutover, and the order in which
    ants-server applies the `ants_devices` `revoked.*` records before it.
  - `ants auth revoke`, enterprise removals, membership sweeps and revoking renewal refusals report each revocation to ants-server
    (`POST …/revocations`, `server` and signer roles only). They count it done only once ants-server answers, which it
    does after it has recorded the revocation and closed the principal's streams.
  - A stream whose principal is revoked gets the event `revoked` and ends. A revocation supersedes queued frames
    even if the producer has already ended for backpressure while the HTTP body is still draining. A replay checks the
    epoch before each batch, so nothing read after the revocation is delivered. The terminal event supersedes queued
    frames on a slow affected stream: it is delivered before EOF even after overflow. An unaffected revocation feed instead signals
    `resync_required` with `slow_consumer`; it must not silently skip a gap.
  - A request remembers the epoch it was authorized at and compares it again before writing its answer. If the epoch
    has moved, the request is authorized again: a late answer to a revoked principal becomes `401 revoked`.
  - A revocation that ants-server learns only from the bus (an account push from elsewhere) applies when it is
    observed. `ants doctor` names any revocation not yet reported to ants-server.

### Errors

RFC 9457 `application/problem+json` with a stable `code`, as forage's API does. A typed `refusal` carries an
operation's own reasons (`TaskRefusal`, the channel and team refusals, and the trail refusals that are free text today
and get typed). `Retry-After` comes with 429 and 503.

| Status | `code` |
|---|---|
| 400 | `invalid_request`, `invalid_cursor` |
| 401 | `unauthenticated`, `bad_signature`, `clock_skew` (with `server_time`), `replayed`, `expired`, `revoked` |
| 403 | `forbidden`, `capability_missing`, `not_yours` |
| 404 | `not_found` (also another colony's path) |
| 409 | `conflict` (an `If-Match` or `last` mismatch), `idempotency_conflict`, `fenced` (re-read the generation and retry), `refused` (with `refusal`) |
| 410 | `gone` (pruned past retention, with `pruned_before`, or an expired or redeemed registration while still retained) |
| 413, 422 | `payload_too_large`, `invalid` |
| 426 | `version_mismatch` (with `protocol`, `min_protocol` and the command that fixes it) |
| 429, 503 | `rate_limited`, `unavailable` |

A 5xx or a timeout never means that something does not exist. The client retries an idempotent request under the same
key.

### Versions

- **Release version, for information:** `Ants-Version: 0.x.y` on every request and answer, shown by `ants doctor` and
  the page.
- **Wire protocol: `Ants-Protocol: N`,** an integer raised by any release that changes the API's wire contract.
  `GET /v1/version` answers `{release, protocol, min_protocol, server}` and is never refused. Every other route may
  answer `426 version_mismatch`.
- **The window (T1).** ants-server serves `protocol` and `protocol - 1`: N-1 is served for as long as `protocol` is
  N, through any number of releases, and dropped only by the release that raises it to N+1. A release raises it by at
  most one. So the service upgrades first, and the CLI, the page and the daemons follow at their own pace.
- **The hosted page gates a bump.** No ants-server release moves to N+1 until hosted Web serves a page at N or later,
  so the deployed page remains supported. A tab still running N-1 when N+1 arrives must reload on 426.
  Self-hosted pages follow the same order in docs/operations.md.
- **What a client does.** A client older than `min_protocol` names `ants update`, or reloads the page. A client newer
  than `protocol` names the service's upgrade (`ants-server update`, hub first). The internal plane keeps today's
  rule: hub and signer first, the other machines after, with automatic installs capped at the signer's release.

## Events (SSE)

### One stream per colony, scopes inside it

`GET /v1/colonies/{c}/events?stream=ID&scope=S1&scope=S2…` opens one stream, `text/event-stream`, carrying every
scope the client asks for. That gives one connection per colony and service in each tab or client process, as mipha
asked on ants-l1m ([several streams per device](#connection-behaviour)). Changing the scopes
means reopening the stream with the last cursor:

- scopes the cursor already covers resume from their positions, except [Home](#home) which refreshes;
- new scopes start with a snapshot;
- dropped scopes are forgotten.

The server holds no subscription state between connections. A stream takes at most 32 scopes.

| Scope | Covers | Position from |
|---|---|---|
| `messages` | Every stored message the principal may read: inbox, notes, approvals, dead, channels, timeline, admin orders (`ants chat`'s feed) | `ANTS` sequence, later the messaging `log_seq` |
| `thread:<id>`, `channel:<name>`, `inbox:<name>` | The same, narrowed | as `messages` |
| `thread-states:<human>` | The human's reminders, snoozes, marks and done states (home counts); an explicit undo leaves the `undone` marker for dream | the threads bucket, later the messaging second head |
| `board:<b>`, `task:<id>`, `queue:<holder>`, `boards` | Task rows, removals included, by key | `ants_tasks` sequence (kept as the task `log_seq`), the boards and the queue head |
| `milestones`, `milestone:<id>` | Milestone snapshots, re-evaluated by the keeper when their tasks change | task `log_seq` |
| `jobs`, `job:<id>` | Job records (planned, [jobs.md](jobs.md)) | the jobs bucket, later the task `log_seq` |
| `trail-runs`, `trail-run:<id>` | Run records and progress | the trail runs bucket, later the trails log |
| `colony`, `teams`, `channels` | Ants, profiles, teams and channels | their buckets, later directories |
| `admin:<machine>` | Admin order outcomes | `ants_machines`, later directories |
| `revocations` | Revoked devices, keys and names, for the forge and `server` roles only (Anthub in stage 7) | `ants_devices` `revoked.*`, later the security log |
| `home:<human>` | The human's home: unread, waiting-on-me and attention items ([Home](#home)) | Home revision covering data and authority inputs |
| `status`, `presence` | Ant status is live only; opening presence sends held records, then live puts. Both are **ephemeral**, with no replay position | none |

ants-vct's derived scopes (lead digests) and its incremental home are added to this stream later, under ants-fhl and
ants-n78.

### Home

T6 assigns computation to ants-server and leaves independent verification with each reader
([clients.md](../spec/clients.md), ants-vk3). Web never recomputes Home or reads a claims directory.

- **One result.** `GET …/home/{human}` and every `home:<human>` snapshot and change return the same `Home`
  entity. Refuse another human with 403. Use ants-client for unread counts, waiting-on-me and attention items.
  The CLI, `ants chat` and Web consume that result. The server checks authority before applying assistant marks.
- **Evidence.** Publish `Home` and `HomeEvidence` in `ants_proto::api`. One atomic envelope binds colony, human,
  restore epoch, Home revision, authorization epoch, observation time, result and evidence. The result names its
  assistant basis (`included` with ant and key, `excluded`, or `unavailable` with no count). Each named lookup
  distinguishes present, confirmed absent and unavailable. Include only this human's standing `AssistantGrant`,
  read from `ants_humans`, and the designated ant's current `AssistantRecord` and the revocation lookup for that
  record's exact public key, both read from `ants_devices`.
  Carry original signed records as unpadded base64url bytes. Use a tagged key status with the queried key and
  observation revision. Require the observation to match the envelope's authorization epoch. Use only a
  current authenticated response or live stream for key status. Never reuse evidence across revisions.
  No listings, separate human device key lookups or writes. Stop at the first conclusive exclusion; a malformed
  stored grant excludes marks without querying the assistant record or key and preserves the original bytes.
  Never turn a failed lookup into absence.
- **Reader checks.** Use the colony account already trusted by the device and the authenticated service origin
  for current named reads and their absence. Never take a new trust root from Home. Independently verify the
  grant JWT at issuance, device signature, human, designation and grant ordering under `AssistantGrant` and
  `Grants`. Verify the current record's JWT against that account, ant name, expiry and `assistant_of` human.
  Match the key status to its subject and require it unrevoked. A withdrawal, confirmed absence, invalid claim
  or revoked key excludes the marks. Accept the server's count only when the independently derived basis agrees.
  A missing required proof, uncertain read or disagreement makes the count unavailable. Never infer zero.
- **Freshness.** Home reads ANTS at one fixed cut and its other inputs at one consistent revision. A data commit
  during the computation does not discard the result: publish it and refresh within the coalescing limit. A change
  of authority during the computation discards the result and clears the published value at once. GET and reopen
  accept only a Home whose computation began after every data change the server had seen when the read began. Refresh
  on thread, state or task changes and invalidate on designation, record, expiry, key status or verification
  availability changes, including recovery. Watch `ants_humans` and `ants_devices` for grant-only and
  assistant-record or revocation writes. Advance the Home revision even for evidence-only changes. Fence
  pending replies immediately. Coalesce recomputation to once per second per watched human. Do no background
  work for unwatched humans. Discard superseded replies and pending verification results across GET and SSE.
  At expiry or disconnect hide the affected count. On every reopen send a fresh Home snapshot before display,
  even for a valid cursor. Other scopes resume normally. Never replay a historical count as current authority.
- Forge events are not an ants scope: clients read Anthub's own stream (hub-f6r), and ants keeps only the links on
  tasks.

### Events

```
event: snapshot      data: {"scope", "part", "last", "watermark", "entities": [{"kind","key","rev","body"}…]}
event: change        data: {"scope", "kind", "key", "rev", "op": "put"|"delete", "body"?}
event: resync_required data: {"scope", "reason": "stale_cursor"|"epoch"|"source"|"gap"|"slow_consumer"|"scope_revoked"}
event: revoked       data: {"reason"}                       (the stream ends)
event: status        data: {StatusEvent}                    (ephemeral, no id)
event: presence      data: {human, device, following, since} (ephemeral, no id)
: keepalive                                                 (a comment every 15 s)
```

- **`id:` is the cursor** after the event, on `snapshot` (on its last part) and `change` events. Ephemeral events
  carry no `id`, so by SSE's own rule they never move `Last-Event-ID`.
- **Presence on open.** Opening `presence` sends each held presence before live puts; deletes and expired entries
  are not replayed. `following=inbox` and `following=approvals` are repeatable query parameters; a human device
  may use either or both. The service renews it while any stream of that device follows it and removes it when the
  last such stream ends or revocation closes it. Principals without a human device cannot request `following`.
- **Dedupe by entity and revision, per scope.** Each change names `(kind, key, rev)`. A client keeps the highest
  `rev` per entity in each scope, and drops anything at or below it. That also absorbs the overlap between a snapshot
  and the changes after its watermark. The state is per scope because `board:<b>` and `task:<id>` share entities.
- **`resync_required` discards the scope.** The client drops the scope's entities and their rev memory, since after a
  restore or a fresh-log cutover revs can go back. Then, for every reason but `scope_revoked`, a snapshot of that
  scope follows.
- **`scope_revoked`** means the principal may no longer read the scope. No snapshot follows, the scope leaves the
  cursor, and the client purges what it cached for it. That way an empty snapshot and a lost right never look alike.
- **Order.** Within a scope, events come in `rev` order, which is commit order (sql-storage invariant 4; before the
  cutover, the stream sequence). Across scopes there is no order. A client never derives one from the arrival order of
  two scopes.
- **Snapshots** read one consistent state. The `watermark` is the head at that read. Changes with `rev` above it
  follow, and a large snapshot comes in parts. Only the affected scope is re-snapshotted after a `resync_required`.
  The last part completes the snapshot, which then replaces the scope's whole entity set: an entity missing from it is
  deleted. Message scopes are bounded windows, not whole sets (next point).
- **Message snapshots are bounded.**
  - A `messages` or `inbox:<name>` snapshot holds the latest 100 messages the principal may read.
  - A `thread:<id>` or `channel:<name>` snapshot holds the latest 100 of that thread or channel.
  - Each carries `history`, a cursor into the read routes (`…/threads/{t}/messages`, `…/inbox`) for what is older.
  - The replace rule applies to the window only: messages older than the window stay in the client's cache and are
    reached through `history`.
  - Except after `resync_required`: it discards everything the client cached for the scope, beyond the window too,
    since a restore or a fresh-log cutover can change that history as well.
- **Sealed content stays sealed.** A message's `sealed` object travels byte for byte as stored. ants-server never
  opens it and never indexes, summarizes or logs its text. The CLI opens it with the device's encryption key. A web
  device has none and shows `[sealed]` (docs/auth.md).
- **Bodies** are the records' own JSON, the same bytes the read routes answer. A record larger than 256 KiB is sent
  without `body`, in a change or as a snapshot entity alike, and the client fetches it.

### Cursors

- **Opaque to clients.** A cursor is base64url of a CBOR map authenticated with an HMAC under ants-server's cursor
  key, kept in the recovery store and rotated with one key of overlap. The [host stream](#hosted-directory)
  substitutes its host and reader bindings. Colony cursors contain
  - `v`, `server` (the store's incarnation), `colony`, `principal` (kind, name and device, not the JWT, so a renewal
    keeps the cursor), `epoch`;
  - per scope: `source` (`js` or `sql`, with the source's incarnation, which is the "source generation") and `pos`.

  A cursor that fails its HMAC, names another colony or another principal, or is malformed answers
  `400 invalid_cursor`.
- **Resume.**
  - A reconnect sends `Last-Event-ID`. Except for Home, ants-server replays rows after `pos` from each log:
    batched direct gets on the stream before the cutover, `log_seq > pos` after it. The rights are checked as above.
  - It sends `resync_required` and a fresh snapshot for a scope when:
    - the position is older than the replay window (`stale_cursor`, judged by the stored time of `pos`);
    - the epoch differs (`epoch`: after a restore);
    - the source or its incarnation differs (`source`: at the cutover of a domain whose log starts afresh, such as
      trails or directories);
    - the position is ahead of the head or missing from the log (`gap`).
- **Across the SQL cutover.** The messaging and task logs keep their stream sequences as `log_seq`
  ([sql-storage.md](sql-storage.md#domain-logs-revisions-and-cursors)), so their cursors survive the cutover unbroken.
  Domains with a fresh log resync once.
- **A move keeps the epoch** (ants-pgd), so cursors survive it. A restore raises the epoch, so every scope resyncs.
- **The replay window** is a server setting, `[server] replay_window`, 24 h to start. ants-zf9 and hub-g6t benchmark
  it, and Quang picks the final value from their data. It bounds replay only. Messages to a human stay in the stored
  record for their retention, and a client reconnecting after the window gets them in the snapshot of its inbox.
  Offline delivery never depends on the window.

### Connection behaviour

- **Open.** The service answers 200 once the request, rights and cursor are checked and its sources are open.
  Each scope's snapshot or replay follows when ready, in any order. Until its last part arrives a scope is loading:
  clients show it as such, or as stale if cached, never as empty. Home stays unavailable until its fresh snapshot.
  A snapshot read that fails is retried on the open stream. An `id` covers only scopes already delivered.
  The checks and source setup are bounded at 3 s, then return 503 with `Retry-After`; Home never holds headers.
  A stream with trail scopes and no task scope still reads its snapshots before it answers.
  Snapshot retries back off from 1 s to 30 s. GET Home bounds its wait at 4 s, then returns 503 with `Retry-After`.
- **Reopens.** The page adds `task:<id>` or `thread:<id>` as it navigates and drops detail scopes on hidden tabs, and
  each change reopens the stream. `/events` allows each principal and colony a burst of 10 opens, refilled at one per
  second, before `429 rate_limited` with `Retry-After`. Each open is its own signed request with its own nonce, within
  the nonce rules above.
- **Several streams per device.** Every tab of a browser, every `ants chat` window and every `--follow` command is
  the same device, and each holds its own stream. An open carries `stream=<id>`, a random id (UUID) the client picks
  once per tab or process and keeps across its reopens, signed with the rest of the query. A new stream replaces the
  older one with the same device, colony and `stream` id, which the client closes and the server ends after 5 s.
  Streams with other ids are untouched. A device holds at most 16 streams per colony; opening a 17th ends the oldest.

- **Retry.** The server sends `retry: 1000`. Clients back off with jitter from 1 s to 60 s, and reconnect when no
  byte has arrived for 45 s.
- **Backpressure.** Each stream has a bounded buffer (1 MiB). A client that falls behind gets
  `resync_required: slow_consumer` for the scopes it lags in, and the stream ends. The client reconnects with its
  cursor.
- **Lifetimes.** A one-shot command opens no stream. `--follow` commands, `ants chat` and open pages hold one per
  colony and drop scopes with their last view. Hidden tabs pause detailed scopes (web-os8). Lifetimes are ants-n78's
  for the CLI and web-os8's for Web.
- **Cost.** One task per open stream, woken by commit notices. There is no per-colony timer or poll, and dormant
  colonies cost nothing (the ants-l1m rules).

## Local and remote

| Concern | Where it runs after the split |
|---|---|
| Bootstrap | `ants-server auth init` and `ants-server setup` on the operator's machine, `ants-server init` against the hub. No client creates streams or buckets. |
| Signer | `ants-server signer` on the account-key machine, reached on the bus as today. Clients reach registration and renewal through ants-server's `/registrations` and `/renewals`, which relay the request on `ants.login.*` and `ants.renew.*`. Bootstrap credentials are no longer needed by any client. |
| Keeper | Inside `ants-server serve` (the keeper split, ants-292.6, lands here). The task domain's SQL cutover needs it there. |
| Workers | `ants-node daemon`, one per colony per machine. Harnesses, worktrees, sense and leaf store and forward stay local. |
| MCP | Served by the daemon on loopback or `mcp.sock`. `ants-node mcp` is the stdio bridge harnesses launch. |
| Upgrades | `ants-server update` for the hub, `ants-node update` for worker machines and `ants update` for the CLI. Hub first, then the other machines, then clients, within the protocol window. |
| Remote user commands | Everything in the CLI's list above, from any machine that reaches ants-server. Nothing in it reads the local daemon's state. |
| Doctor | `ants doctor` (CLI): config, credentials, the server's reachability, version and protocol, clock skew, then `GET …/health` (stores, outbox and ingester lag, daemons and versions across the colony, revocations not yet reported). `ants-server doctor`: the service's checks (stores, listener, TLS and HTTP/2, `allowed_origins`, signer), plus the trail worker only when its config lists ants; no installed daemon unit means looking for a sibling `ants-node`, then `~/.ants/bin` and `PATH`, failing if absent. `ants-node doctor`: today's machine checks (daemons, harnesses, leaf, units, trail worker). |

### Devices and registration

- **Device identity does not change.** Each device has an NKey (Ed25519) and, except on web devices, an X25519
  encryption key bound in its user JWT, and both seeds stay on the device.
- **Login (ants-f5w, 2026-12-20).** For self-hosted colonies `ants login --server URL` posts keys and identity to
  `POST …/registrations` and polls for a sealed answer. Self-hosted colonies retain manual issuance with
  `ants auth user NAME --human`. For provider-free login an existing human member approves each device.
  A self-hosted operator can also configure enterprise OIDC. Hosted CLI pairing, passkeys and the hosted team
  owner's per-colony issuer configuration stay with accounts. Human clients use colony credentials on colony routes.
- **Self-hosted web registration.** The page generates a nonextractable Ed25519 signing key locally or refuses
  enrollment. The web variant of `POST …/registrations` carries the public key, human and web privilege only.
  It needs neither a recipient X25519 key nor the native sealed reply key. The signer fixes these fields and the
  colony under an opaque registration id. Unsigned creation and polling prove no possession. Web polling returns
  only status and, after approval, a short-lived random challenge and expiry. It never returns credentials. A refusal
  returns `200` with `state: refused` and the approver's reason until the registration expires. An expired entry still
  retained by the signer returns `410 gone`; once a later creation prunes it, polling returns `404 not_found`.
  A redeemed web registration returns `410 gone` while retained, then `404 not_found` after pruning. A polling client
  treats `404 not_found` for its own registration as expired too; a missing or foreign id also returns `404`.
  A native terminal may still poll a terminal sealed answer after expiry while it is retained.
- **Redeem once.** For `POST …/registrations/{id}/redeem` sign the UTF-8 fields `ants-web-registration-v1`,
  colony, registration id, human, literal `web`, pending public NKey, challenge (base64url without padding) and
  expiry (decimal Unix seconds), in order joined by LF without a trailing LF. Reject embedded newlines.
  Send the challenge and unpadded base64url Ed25519 signature. The signer rebuilds the bytes from immutable
  state, checks approval, expiry and proof against that key, and atomically consumes the challenge and
  registration once. Return only the colony-signed web JWT bound to that key over TLS with `Cache-Control: no-store`.
  The page verifies issuer, subject, human, web role and expiry before accepting it. A lost result requires fresh
  registration. Hosted callback redemption and new-key proofs retain their accounts domains. No ants session
  or Anthub credential is accepted or issued here.
- **Approval over HTTP** (ants-jbg option A). List and decision require device signatures. In `ants chat`,
  `ants login approve` or the page, show the colony, name, target key fingerprint and requested privilege.
  Relay the signed decision unchanged to the signer. Bind it to the immutable registration, colony, target keys,
  approving device and explicit grant. Check the approver's current authority again when consuming it once.
  Web devices can approve only non-admin devices and can never receive admin. Check both ends at the signer.
  Admin requires an authorized non-web approver and fresh authentication for this grant even from an admin
  terminal. For hosted pairing a passkey can supply freshness, but only the initiating non-web
  approver can confirm the grant (docs/design/accounts.md). Only the signer holds the account key and signs.
- **Provider-free admin confirmation.** The decision endpoint returns a single-use signer challenge bound to
  the colony, authenticated human and device, registration id, target name and keys, admin grant and expiry.
  The same terminal submits the signed decision with the challenge and fresh local authentication response
  through that endpoint. The signer verifies the response against the initiating human's previously bound
  credential and rechecks the original device's authority. A device signature alone is insufficient.
  Reject a different human's proof even from a signer operator. Test successful remote approval with nobody
  at the signer, refusal of substituted proof, and rejection of expired or reused challenges.
- **Device keys.** The CLI publishes its device JWT to the directory of device keys with `PUT …/device-keys/…`
  instead of writing `ants_devices` itself, under the same rule: a human writes only its own entries. Senders read
  the keys with `GET …/device-keys`, and still verify each JWT themselves before sealing to it.
- **Renewal** is `POST …/renewals`, relayed to the signer as `ants.renew.<name>`, using local standing.
  Ordinary renewal works during a provider outage. Check the grant and revocations atomically with rotation.
  Authenticated enterprise removal or account deletion immediately withdraws that colony's grant, revokes all
  its keys for the member and triggers the revocation fences above. Periodic checks cover missed notices
  ([accounts.md](accounts.md#enterprise-oidc-and-membership-removal-ants-29223)).
  Test both paths against a concurrent rotation, live streams and reconnects. Other colonies stay connected.

### Offline behaviour

- **Workers keep working offline.** A leaf machine's daemons serve their ants through a hub outage as today, their
  writes held in `ANTS_OUT` and the sense outbox.
- **Clients need ants-server.** A CLI or page that cannot reach it fails a write at once, naming the server and the
  cause, and sends nothing. It never queues silently. That loses one thing: a human on a leaf machine can no longer
  send while the hub is down (T3). Reads show what the client last fetched, marked stale.
- **Nothing is lost while a client is away.** Delivery to humans is the stored record. A reconnect inside the window
  replays, and one beyond it gets a snapshot. Waits, deadlines and wakes run on the server and never on a connected
  client (ants-fhl).

## Fit with neighbours

- **sql-storage.md (ants-3mb).** ants-server is the same process. The API is its only write path for clients. Its
  cursor `<epoch>.<log_seq>` is this design's per-scope `pos` with `source: sql`. Its read caches keep pre-split
  readers working until the [switch](#migration-order), after which no client reads a bucket. It needs no change for
  this design. The split relies on the writer rules, revisions and cursor semantics in #411. Stages 1–5 can run
  against JetStream without the SQL implementation.
- **Anthub (hub-f6r).** Both services follow the conventions in the next section, each with its own OpenAPI document,
  routes and credentials. Anthub keeps its own sessions. ants checks each signed request (T8). Anthub may use
  `ants_proto::api`'s shared types and moves off the bus last (T5). ants has no dependency on Anthub.
- **forage /v1/events.** Same semantics, different names:

  | forage | ants |
  |---|---|
  | `Forage-Protocol`; before 1.0 it serves only N (quang, 2026-12-22, forage-3yi); `426 version_mismatch` | `Ants-Protocol`; serves N and N-1 (T1); the same `426` |
  | problem+json errors with a stable `code` | the same |
  | event ids that carry the store generation | cursors that carry it |
  | a `reset` event | `resync_required` |
  | a 5xx never means gone | the same |

  Forage stays generic and independent, and ants copies no forage code.

### Conventions shared with Anthub

ants adopts all of these for ants-server. For Anthub they are a **proposal**, which hub-f6r decides; Anthub's API today
differs on several of them, as noted. Each service implements its own.

1. **Versions** (proposed to Anthub). `<Service>-Version` for information and `<Service>-Protocol: N`.
   `GET /v1/version` is never refused. Each service serves N and N-1 (T1). Anthub today refuses clients older than
   the server with 426 (web exempt), under `/api`, with no unrefusable version route.
2. **Errors** (proposed to Anthub). RFC 9457 with a stable snake_case `code`, typed `refusal` details and
   `Retry-After`. A 5xx never means gone. Anthub answers `{error, reason}` today.
3. **Authentication is each service's own.** ants-server verifies signed device or directory-reader requests
   under its own domain separator and issues no bearer tokens. Anthub keeps its sign-in sessions
   and bearer tokens (ants-f5w), with Basic for git smart HTTP, which cannot be signed per request. Neither service
   accepts the other's credentials.
4. **The SSE envelope**, for ants-server's stream and any entity stream Anthub adds (proposed to Anthub):
   - Events: `snapshot` (parts, `watermark`), `change` (`kind`, `key`, `rev`, `op`), `resync_required` (`scope`,
     `reason`), `revoked`, ephemeral events without `id`, and a 15 s keepalive.
   - Colony streams take scopes as query parameters. The separate host directory stream has one fixed scope.
5. **Cursors**, for the same streams:
   - Opaque, authenticated by the server, and bound to service, tenant, principal, scope, source generation and restore
     epoch.
   - Replayed within the service's window, else `resync_required` and a scoped snapshot.
   - Clients dedupe by `(kind, key, rev)`.
6. **Authorization.** Rechecked on request, replay and delivery. A revocation raises a per-tenant epoch, closes the
   principal's streams and fences late answers. Another tenant's path answers 404.
7. **Logs are exempt.** Anthub's CI log streams keep their own design: `run` and `from` query parameters, `log`, `end`
   and `reset` events, no `id` or `Last-Event-ID`, no `revoked` event (the stream ends), and their own limit of 8 per
   reader. Conventions 4 and 5 do not apply to them. If Anthub adopts convention 2, a read from before a log's retained
   start maps to `410 gone`.

## Migration order

Readers that work both ways ship first, then clients move, then one switch closes the bus to clients. Each stage is
its own release, or several, and can be rolled back on its own.

1. **Contract.** `ants_proto::api`, schemars, `api/openapi.json`, the vectors and the conventions. No behaviour
   changes.
2. **ants-server serves, beside everything.**
   - The crate rename. `ants-server serve` serves the API and SSE over today's JetStream stores, reading what the
     current writers write. Its writes go through the current writers (the inbox publish, the keeper's requests).
   - Credential kind `server`, under the next permissions version. It is added to existing colonies with `ants auth
     push` and a reissue, as any new kind. Anthub's forge credential is accepted under it unchanged, as it is under
     stage 5's.
   - The old `ants` CLI and the page keep working on the bus.
   - Rollback: stop `ants.server`. Nothing else depends on it.
3. **The CLI moves.**
   - The new `ants` CLI ships, over HTTP only, beside `ants-server`. `ants chat` takes its feed from SSE (ants-n78).
   - A machine may run the new CLI or keep the previous release's `ants` binary, since the bus and the stores still
     serve the old one.
   - Rollback: reinstall the previous `ants`.
4. **Web moves** (web-2x5): the page switches to TypeScript over HTTP and SSE once the hubs serve the API.
   Rollback: redeploy the previous page, as the hub's WebSocket listener is still open.
5. **The switch.**
   - A permissions version in which human, web and bootstrap credentials carry no bus rights at all. Only
     internal-plane kinds keep them (host, ant, keeper, signer, server, leaf, channel manager, webhook, observer; forge
     until stage 7).
   - The hub's WebSocket listener for pages closes, with its `websocket.allowed_origins` and its doctor check.
     Cross-origin pages use stage 2's `[server] allowed_origins` ([CORS](#browsers-cors-and-http2)).
   - Gate: ants-server's metrics show no client connection on the bus for 7 days, and `ants doctor` lists any that
     remain. Every site entry the hosted page serves names `ants.url` (web-6sk), as the metric misses an entry nobody
     opened in those days. An Anthub release built on the ants-proto of this permissions version is deployed first, so
     that its forge credential and its readers of the bus keep working. It may be a v0.7.x patch or a release from
     Anthub's main, which also carries Anthub's switch to its protocol 1.
   - Rollback: reissue with the previous templates and reopen the listener (sql-storage's fence, in reverse). Stores
     are untouched.
6. **The SQL cutovers** (ants-3mb) go behind the API in sql-storage's order. They are invisible to clients but for
   one `resync_required` in fresh-log domains. They need stage 2, and the task domain needs the keeper in ants-server.
   They do not wait for stage 5. Until stage 5 the read caches serve the old readers.
7. **Anthub moves last** (T5). Anthub switches all five flows before giving up bus access.
   - forge events into `POST …/forge/events`, idempotent by event id;
   - forge state through `PUT …/forge/state/{key}`, with a reconcile at Anthub's startup;
   - its task reads through the API;
   - revocations through each colony’s `revocations` scope;
   - the [host directory](#hosted-directory) through its independent reader, bootstrapped before colony access.

   Keep both reader and forge bus access until Anthub validates all five flows, the [directory tests](#verification)
   and rollback (ants-jbg.17, hub-7j5). Drill switching back to bus readers from a verified snapshot and reconciling
   forge state. Only then reissue reader and forge credentials without bus rights and retire old bus grants.
   After withdrawal, restore bus grants before rolling back the consumer.

**Mixed-version windows.**

| Pair | Before stage 5 | After stage 5 |
|---|---|---|
| Old `ants` (one binary) and a new hub | Works on the bus | Refused: its human credentials have no bus rights. It names `ants update` |
| New CLI or page at N or N-1, ants-server at N | Works | Works |
| New CLI at N+1, ants-server at N | `426`, naming the service's upgrade | Same |
| Hosted page at N, ants-server at N or N+1 | Works: no release moves to N+1 before the page is at N | Same |
| Daemon at N-1 or N, ants-server at N | Works (internal plane, hub first) | Works |
| ants-server at N, sources on JetStream or SQL by domain | Works: the source is per scope in the cursor | Same |

**Rollback of a release** of ants-server inside the window: reinstall the previous release. Clients at N fall back
within N-1, and cursors stay valid, as the HMAC key and the stores do not change. A rollback across a protocol bump of
two (never shipped) or across a SQL cutover follows sql-storage's rollback.

## Verification

Verification has three tiers. CI gets the jobs below; the e2e harness of today (`scripts/e2e.sh`, Apple container, run
by hand) stays a drill tool. Time budgets are on the job, and a job over its budget fails.

**Per pull request** (ci.yml, the `check` job on Linux and macOS unless named; the whole tier adds at most 10 min):

- **Contract:**
  - the `openapi.json` drift test, with the event schemas and `x-ants-scopes`;
  - the request-signing vectors (Rust here and in ants-web's TypeScript CI), the cursor codec vectors (Rust only),
    and the SSE transcripts (both);
  - Before web-2x5.2/.3 consume the contract, pin one released OpenAPI document, event schemas, vectors and
    matching server. Gate on schema drift and native and headless browser Ed25519 vectors for registration proof,
    empty bodies, ordered repeated scopes, gateway prefix stripping, renewal and signed `fetch` SSE reopen.
    Test substituted keys, wrong colony, expired challenges, concurrent redemption and replay. Verify no
    credential from unsigned polling, no extractable fallback and no web admin grant in either direction.
  - the policy equivalence test of every route and role against permissions v5;
  - each error code reachable from a test and documented;
  - Hosted browser requests and SSE opens go through the same origin without preflight. A routing hint alone
    cannot read private data or submit a write. Valid signed calls work with the hint present, stale or absent.
  - CORS: preflight and answer headers for an allowed origin (`Allow-Methods` included, with a PUT and a DELETE
    preflight), and none for any other origin.
  - Several streams: two streams of one device with different `stream` ids both stay open; a reopen with the same id
    ends the older one after 5 s; a 17th stream ends the oldest.
- **Snapshot semantics:** after a restore drill or a fresh-log cutover, a client that resyncs shows the restored
  state exactly, including entities whose rev went back. An entity missing from a snapshot is deleted. A
  `scope_revoked` purges the scope. A renewal keeps the cursor.
- **Home (ants-jbg.11/.13/.15 and web-2x5.3).** Use one recorded colony across ants-client, GET, SSE snapshots
  and changes, CLI, chat and headless Web. Check valid, absent, withdrawn, invalid, wrong-human, expired and
  revoked authority, mismatched basis, outage and recovery. Store a signed grant in `ants_humans` alongside human
  directory entries and dotted non-human keys, with its matching current `AssistantRecord` in `ants_devices`;
  verify GET and SSE include its snoozes without overriding the human's own. Change only the grant, record or
  revocation while connected and disconnected; a withdrawal stops the assistant's snoozes. Reopen, race a late GET
  and require identical results or unavailability. Check another human gets 403 and a sealed preview stays unread.
- **Dependency guard:** `ants` has no async-nats, ants-daemon, ants-sense, ants-trail, rusqlite or sqlx. `ants-tui` has
  no workspace crate but ants-proto and ants-client, and no bus, store or HTTP crate
  ([its guard](#the-chat-crate-and-its-hosts)).
- **Chat:**
  - The model, view, key and command tests move to `ants-tui` with the code, unweakened, and run on a scripted host. The
    tests of bus reads and writes stay with `BusHost` until it goes.
  - One set of host tests, written in `ants-tui` against the trait, runs on both hosts: each request ends in one
    outcome, `next` loses nothing when cancelled, a snapshot removes what its part lacks, a disconnected write fails at
    once.
  - Parts, on the model: with the feed, two threads and a channel holding messages, a snapshot of one thread changes
    that thread alone, also for a message the feed holds too. `Gone` for the channel clears only what it alone held and
    leaves the inbox and its counts. An empty snapshot shows an empty thread, not a lost right.
  - Counting once, on the model: a post reaches the feed, its thread and its channel in each of the six orders. After
    each arrival exactly the rows fed so far count it, and at the end it is one post or one reply, with one activity
    entry and one unread. A message to the human on an open thread marks it read once, when it reaches the feed, before
    or after the thread's part. The same messages in any order, with any repeats, give the same model.
  - Late history, on the model: a thread's history that ends late, with a second part already holding its messages,
    changes no count and leaves the inbox as it was. It keeps what was heard meanwhile, once. One that ends after
    `Gone`, or after the thread was closed and opened again, changes nothing. With a notice that an ant cannot serve,
    then that ant's later answer, an older end with no reply arriving with the thread's history does not bring the
    notice back.
  - Timeline entries, on the model: one record with two calls, held by the feed and by the thread in either order, shows
    both calls, each once. A later record of one of them updates that one alone. Rejected requests of two ants with the
    same request id stay two.
  - `HttpHost` runs against a real ants-server and against recorded transcripts: reconnect with the view marked stale,
    `resync_required`, revocation and colony switching.
  - The parity table moves to `ants-tui`. `ants` checks it against its own commands and the MCP tools' names (it has
    ants-daemon as a dev-dependency), and `ants-operator` against the legacy commands until they go.
- **SSE engine, in process** (ants-server's tests against ants-test-support's NATS, as the daemon's tests run today):
  - reconnect at seeded random points of a snapshot and of a live tail under writes: after the resume, every entity's
    last `rev` equals an authoritative full read, with no gap or duplicate after dedupe;
  - each stale cursor (past the window by a test clock, another epoch, another source, ahead of the head) yields
    `resync_required` and a correct snapshot of that scope only; a tampered, another colony's or another principal's
    cursor yields `400 invalid_cursor`;
  - revocation during a live tail, mid-replay and mid-snapshot: nothing read after it is delivered, the stream ends
    with `revoked`, the next request answers `401 revoked`, and a slow handler's late answer is fenced; for a device,
    a key, a whole name and a role lost on renewal;
  - idempotency: a crash between commit and answer, then a retry under the same key, gives the same answer and one
    record;
  - sealed content: a sealed message and attachment round-trip byte for byte, and logs, metrics and snapshots hold no
    canary text.
- **Hosted directory (also a stage 7 gate).** Start a shared Anthub with zero colony JWTs, two colonies and
  a second registered service. Verify initial activation, disconnected replay, live rotation of forge credentials
  and stale-cursor recovery. No phase exposes the other service's credentials. Rotate the reader key during a
  snapshot and check the old stream stops. Reject a colony forge JWT on the host route, a reader on colony
  routes and a host cursor on colony streams. Verify each colony receives only its own revocations.
  After a completed snapshot, sign up a new person while connected. Repeat with another signup during a disconnect
  inside the replay window. On live delivery and on valid resume, resolve the new handle and confirm the creator's
  initial membership for an invitation without a later membership change or forced resync. Interrupt delivery
  between same-`seq` colony and membership rows and verify both survive restart, in order, before activation.
  On both cold start and forced resync, deliver membership at `seq=2` before the active colony entry at `seq=1`,
  with valid credentials. For resync, persist membership at 2 beforehand. Without another change, verify activation
  with exactly the current members. Replay older membership and verify it cannot overwrite the set. Repeat with
  a terminal bus key and a deleted person and verify higher sequences cannot restore access.
- **Isolation on SQLite:** two colonies on one ants-server with identical ant, board, task, thread and trail names
  and pull request numbers. Every route and scope of one shows nothing of the other, cross-colony paths answer 404,
  and cursors do not cross.
- **PostgreSQL**, in sql-storage.md's own job (a pinned PostgreSQL 19 service container on the Linux job, never
  skipped silently; [sql-storage.md](sql-storage.md#ci-and-tests)): the same isolation test, plus row-level security
  holding with the application's checks disabled in a test build. It runs only once ants-server has a SQL domain,
  so it is not this epic's to add first. Hosted ants on PostgreSQL is sql-storage's scope (ruling A there).
- **Windows** (the `windows` job): the CLI's clippy and release build, the vectors, and the CLI's commands against a
  mock `Api` that replays recorded transcripts. No ants-server runs on Windows, so the Windows CLI is covered by the
  contract and the transcripts, and by the e2e job's Linux server below.
- **Footprint** (the `check` job's existing step): `scripts/footprint.sh` and `check.sh --footprint` run
  `ants-node daemon`, and its 10 MB idle budget stays. `ants-node` links no HTTP API server, SSE engine, keeper or SQL
  pool, which are `ants-server serve`'s. `serve`'s idle memory is measured and reported, with no budget until ants-zf9
  sets one.

**Nightly and release gate** (new workflow `e2e.yml`, on a schedule, on dispatch, and called by release.yml before
it publishes; at most 45 min):

- **CLI-only install** (Linux and macOS runners, ubuntu-26.04 and macos-26): the job starts `ants-server serve` and a
  daemon from the build, then on a clean HOME with only the `ants` binary, no `nats-server` and no route to the bus
  port, the CLI logs in and sends, reads and answers messages, creates and changes tasks, reads boards and milestones
  and follows a trail run's progress live. A Windows runner does the same against the Linux job's server, reached
  through a job service URL; until that runner exists, Windows stays on the per-PR transcripts.
- **Version pairs:** a matrix of CLI and page protocol N-1, N and N+1 against ants-server at N, plus daemons at N-1
  against N. N-1 is the archive of the latest release whose protocol is N-1, downloaded from the GitHub release and
  checked against a digest pinned in the repo (`crates/ants-server/previous.sha256`, as `nats-server.sha256`). The pin
  moves only with the release that raises `protocol`, to that release's predecessor; releases at the same protocol keep
  it. N+1 is a test build with `ANTS_PROTOCOL` raised by one behind a test-only feature. The supported pairs work and
  the others fail with `426` naming the fix. The first release with the API has no N-1 and runs N and N+1 only.
- **Upgrade recovery:** with streams open and writes running, replace the previous release of ants-server by the new
  one and restart it; clients resume without loss or duplicates. Then roll back to the previous release with the same
  check.
- **Reconnect under load:** the per-PR reconnect test at 10 times the writes and connections, with real process kills
  instead of in-process drops.

**Drills** (by hand, recorded on the task, before stage 5 and before each release that changes the API):

- operator install and restart: `ants-server setup` from the archive on a Linux and a macOS machine, then a restart
  through the service manager during writes: nothing lost, and clients resume;
- worker install: `ants-node setup` from the node archive on a second machine joining that hub as a leaf, then an
  ant run on it and a restart of `ants.daemon`: the ant resumes;
- the stage 5 gate on a real hub: its metric and its doctor check;
- a restore drill (with ants-pgd) that moves every cursor to `resync_required: epoch`.

## Surfaces

| Surface | After the split |
|---|---|
| CLI | The command list above, over HTTP. `--server` replaces `--nats` and `--js-domain` for user commands. Operator commands move with their names to `ants-server` (hub roles) or `ants-node` (worker roles), by role. |
| `ants chat` | Unchanged views, from [`ants-tui`](#the-chat-crate-and-its-hosts). Its feed is one SSE stream per colony (ants-n78). Its credentials view applies the per-device approval rules over HTTP (`…/registrations/{id}/decision`); the signer alone signs. |
| Web client | Signing-only redemption and independent Home evidence checks over the API and SSE (web-2x5). No bus, no WebSocket and no bootstrap credentials. Forge views read Anthub. |
| MCP tools | None new and none changed. They may answer `fenced`, `not_yours` or `unavailable` once their domain is on SQL, as sql-storage says. |
| Admin orders | Sent with `POST …/admin-orders`. The proof is the admin device's own, verified by the machine. The ops are the same. |
| `ants doctor` | Split into the client half (`ants doctor`) and the machine halves (`ants-server doctor` for the service, `ants-node doctor` for a worker machine). The service's `…/health` feeds the first. |
| Docs | Rewritten: docs/operations.md (three installables, units, restart, upgrade order, the stage 5 runbook), docs/cli.md (the three command sets), docs/transport.md (the API beside the bus, the page's WebSocket removed at stage 5) and docs/auth.md (device-signed HTTP, the `server` kind, the permissions versions of stages 2 and 5). New: docs/api.md, pointing at `api/openapi.json`. |
| contrib/skills | The CLI messaging skill gets `--server` and `ants login`. The trails and board skills need nothing, as they use MCP tools. |

## Work breakdown

Each item is a task under ants-jbg on board ants unless named otherwise, blocked by this design's approval. The
owners are proposals; ganondorf assigns.

| # | Work | Owner | After |
|---|---|---|---|
| 1 | `ants_proto::api`: routes, policy table, error codes, event envelope, cursor codec, schemars, `openapi.json` drift test, vectors | ganondorf-wire | design |
| 2 | Splitting today's crate into `ants-server` and `ants-node`, the new `ants` crate skeleton, both dependency guards, ants-client's `Api` seam replacing `Transport` | ganondorf-cli | 1 |
| 3 | `ants-server serve`: listener, TLS with HTTP/2, CORS and `allowed_origins`, device-signed auth, colony resolution, `server` credential kind and permissions version, policy enforcement, revocation epoch and fences, `/revocations` | ganondorf-auth | 1 |
| 4 | SSE engine: scopes, snapshots, replay from JetStream sources, ephemeral class, backpressure, lifetimes, metrics | ganondorf-daemon | 3 |
| 5 | Messaging, thread states, attachments, reactions, channels, dead letters and queue routes, and home (`…/home/{human}` and the `home:` scope over ants-client's code) | ganondorf-wire | 3 |
| 6 | Tasks, boards, queue and milestone routes and scopes. The keeper moves into ants-server (with ants-292.6) | ganondorf-tasks | 3 |
| 7 | Trails routes and run progress scopes | ganondorf-trails | 3 |
| 8 | Registration including web redemption, renewal and device-key routes, `ants login --server`, retiring bootstrap credentials for clients | ganondorf-accounts | 3 |
| 9 | Colony, teams, machines, memories, settings and admin order routes | ganondorf-harness | 3 |
| 10 | CLI user commands over the API, `ants chat` over SSE (with ants-n78), `ants doctor` split | ganondorf-cli | 2, 4-9 |
| 11 | Packaging: release.yml's three builds and archive sets, units, `ants-server` and `ants-node` `setup` and `update`, `ants update` for the CLI, the footprint script and CI step on `ants-node daemon`, docs/operations.md install and restart | ganondorf-upgrades | 2 |
| 12 | CI: the per-PR tier's jobs and budgets, `e2e.yml` (CLI-only install, version pairs with the pinned previous release and the N+1 test build, upgrade recovery, reconnect under load), release.yml calling it, the Windows transcripts | ganondorf-ci | 4-10 |
| 13 | Stage 5 switch: the permissions version without client bus rights, closing the page listener, the gate's metric and doctor check, runbook and rollback | ganondorf-auth | 10, web-2x5.5 |
| 14 | Docs (docs/api.md, docs/cli.md, docs/transport.md, docs/auth.md) and contrib/skills, with each item above carrying its own part | each owner | each |

**Item 10's chat (ants-jbg.18)** lands in this order. Each slice is its own pull request or several, compiles, and
keeps the legacy chat working with its tests.

1. **The crate** (ants-jbg.18.2, as are 2 and 3). `ants-tui` with its guard, the slash grammar, which ants-jbg.19 waits
   for, and the leaves that name no connection: styles, text, markdown, input, selection, the key table.
   `ants-operator` uses them from there.
2. **The seam.** `Host`, `Wanted`, `Request`, `Update` and `Part` in `ants-tui`, with the shared types they carry moved
   down as above. `ants-operator` implements `BusHost` around today's `Feed`, `Reads`, `Exec` and `Watched`. The model
   and views, still in `ants-operator`, go through it and stop naming async-nats, ants-daemon and `connection::Nats`.
   The model counts each message once from here on, with the tests of parts and of counting once. No behaviour changes
   but the one named there.
3. **The move.** The model, views, commands, loop and terminal go to `ants-tui` as file moves, with their tests.
   `ants-operator` keeps `BusHost` and its tests.
4. **`HttpHost`** in `ants` (ants-jbg.18.3): the stream, Home, threads, question and tool cards, the command bar and
   colony switching, with their reads and writes.
5. **The other views over it:** channels, teams, people and ants (ants-jbg.18.4), and work, boards, milestones and
   trails (ants-jbg.18.5), with their reads and writes.
6. **Parity** (ants-jbg.18.6): the credentials view, settings and what is left. The parity test passes for `ants`, every
   `Request` and `Wanted` has its HTTP operation, and the tasks of
   [what the HTTP host still lacks](#what-the-http-host-still-lacks) are done. Only then does `ants chat` open.
7. **The legacy chat goes** (ants-jbg.20). `BusHost` and the `chat` and bare-command entries of `ants-operator`
   (today's `ants-node chat`) are deleted, after a release has shipped slice 6 and before item 13. Who still needs the
   bus keeps that release's `ants-node`.

Until slice 6, `ants chat` and bare `ants` in the independent CLI keep refusing and name ants-jbg.18. One constant in
`ants` holds the refusal, so slices 4 and 5 compile and lint while only their tests reach them, and slice 6 removes it.
There is no preview flag and no partial screen, and a view whose route is missing is never dropped.

On other boards: web-2x5 (mipha) for the TypeScript client and its tests against the released ants-server, and hub-f6r
(daruk, purah, sidon) for Anthub's side of the conventions.

## Service split decisions

Quang chose T1–T8 on 2026-12-20 (ants-jbg.1, reply to 01a291e3-1736-761a-b854-813b7efe0a7e).
T1 and T8 supersede the joint recommendation in #colony 01a27cea.

- **T1. Support the current and previous API protocols.** Open tabs and CLIs can span a service upgrade.
  The window advances on a protocol bump, regardless of release count. Stores and the internal bus remain outside it.
- **T2. Keep workers on the bus.** Leaf store and forward lets daemons keep working during a hub outage.
- **T3. Fail disconnected writes immediately.** Clients mark cached reads stale. A human on a leaf machine
  loses the ability to send during a hub outage. No client outbox needs reconciliation.
- **T4. Generate OpenAPI from ants-proto.** Check drift in CI so Rust wire types and published schemas agree.
- **T5. Move Anthub last.** Stage 7 replaces the bus contract of principle 7 and product.md “On the bus”
  (ants-lxj, ants-y7z) with ants HTTP and SSE. Anthub retains bus access through the client switch.
- **T6. Compute shared Web views in ants-server.** Reuse ants-client logic and check CLI parity, starting
  with [home](#home). Web consumes the result in TypeScript.
- **T7. Start with 24 hours of replay.** Confirm the window using ants-zf9 and hub-g6t measurements.
  Delivery and retention remain independent of replay.
- **T8. Sign each authenticated ants request.** Each call pays for signature verification. There is no ants
  session that could outlive revocation. Anthub manages its sessions independently.
