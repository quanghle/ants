# Design: SQL authority behind ants-server

Design for [docs/spec/operations.md](../spec/operations.md#what-runs-where), [docs/spec/trails.md](../spec/trails.md),
[docs/spec/sense.md](../spec/sense.md) and [docs/spec/messaging.md](../spec/messaging.md#delivery-promises), whose lines on
where records are kept change with ants-s2q. Planned on ants-m42 (notes 1-6, with purah, mineru and robbie on #colony
thread 01a27ec3-1ffe); built under ants-nf1 by the domain tasks in [Build order](#build-order-and-tasks). The service
that owns the database is the one ants-jbg splits out of the single binary; this document calls it ants-server and
leaves its packaging, HTTP API and event stream to the ants-jbg design. The single-colony move and restore contract is
ants-pgd's; this design gives it the hooks (generation, cursors, receipts) and refers to it.

## Rulings this design records

Quang, 2026-12-16, on #colony 01a27ec3-1ffe (recorded on ants-m42, ants-nf1, ants-3mb):

- **D1, where the authority lives: option A.** SQL owned by ants-server is the stored record of colony-wide data.
  Daemons, the CLI and the web client write it only through ants-server; nothing else opens the database.
- **Library: SQLx for both engines** in ants-server's persistence layer, SQLite and PostgreSQL 19. Node-local SQLite
  (the sense cache and its outbox, `signer.db`, the operator's database, `accounts.db`) stays on rusqlite and is out of
  this design's scope.
- **D3, timing.** SQL is built alongside the ants-jbg split, after ants-ww8 (done 2026-12-19, v0.17.0), with a staged,
  verified cutover per domain.
- **Capacity.** No hub storage increase now (live hub 3.59 of 8 GiB, 495 GiB free); reassess 16 GiB if headroom runs
  low. Trail session storage is reduced by ants-dvz, and this design's `trail_session` (latest valid session only)
  agrees with it.
- **Cutover correction (purah, accepted).** Old writers are fenced before the final snapshot, and the last included
  revision is recorded per domain. Once new writes resume, the read-only old stream is no longer a lossless rollback:
  rollback is a verified reverse transfer of every record committed since, plus the deliveries still pending, keeping
  event ids and signed bytes.
- **Transfer manifest (purah's shape).** Versioned; product, schema fingerprint, tables, ordered column types, row
  counts, hashes of canonical row bytes in key order; one file per table; re-verified on the reopened destination.
- **Recovery A-D (Quang approved, 2026-12-16).**
  - A. Hosted Ants runs on a PostgreSQL 19 cluster of its own, never shared with Anthub, so the two keep independent
    failure domains.
  - B. Internal targets pending measured drills, no customer SLA: hosted primary loss RPO 0 acknowledged commits and
    RTO 5 min, with affected writes suspended while synchronous protection is unavailable; site loss RPO 5 min, RTO
    4 h; a single colony restored to a selected verified point in 1 h for a standard-size colony (defined by ants-pgd);
    a small local SQLite install recovers to its last verified backup (daily at first) within 4 h.
  - C and D, single-colony restore preconditions and the signed-chain gap rule, are ants-pgd's; this design only keeps
    the records they need outside the tenant tables ([Backups and recovery](#backups-and-recovery)).
- **Scaling constraints (joint review).** `colony_id` leads every key, foreign key, query and event position; PostgreSQL
  row-level security with `SET LOCAL` per transaction, background work included; a generation row fences every
  mutation; no per-colony connections, timers or polling.

Not ruled yet, open for Quang on ants-s2q: **D2**, retention (this design keeps today's expiries, below, and makes each a
per-table setting so either ruling is a configuration change), and **D5**, keeping `AdminProof` for audit (this design
keeps it out, as today: verified, then dropped). **D4**, trail runs in flight drained rather than migrated, is a design
choice made here ([Trails](#trails)).

## Problem and invariants

Today the stored record is JetStream: the `ANTS` stream, `ANTS_SENSE`, the `ants_files` object store and about twenty
KV buckets ([stores.md](../architecture/stores.md)). Write authority is NATS key scoping: an ant can write a key only
under its own name, and a message's sender is the subject token NATS pins. Records are rewritten whole, histories are
the stream's, and cursors are stream sequences. That served one hub per colony; it does not serve a hosted service with
many colonies, standby takeover across machines, offline engine-neutral transfer, or the restore targets above.

Every domain keeps these invariants. Each names the risk it closes (R1-R9, ants-m42 note 4).

1. **The writer comes from authentication** (R1). ants-server derives the writer of every row from the authenticated
   principal of the request or, for bus intake, from the subject token NATS pinned; never from a payload's `from`,
   `by` or `ant`. Each table has a writer rule ([Writer rules](#writer-rules)) checked in the same transaction.
2. **Bytes as written** (R2). Every record that is signed, hashed, sealed or compared byte for byte is stored verbatim
   in `raw` (`BLOB` / `bytea`); typed columns are derived from it and never re-serialized into it. No `jsonb`, no `text`
   for payloads: both normalize. The server never decrypts sealed content.
3. **Ids do not change** (R3). A JetStream sequence that is an id on the wire today is kept verbatim as `log_seq`, new
   rows continuing from the source's last stream sequence plus one (ants-v4p replaces the stream sequence in every proto type).
4. **Cursors follow commit order** (R4). Each colony's domain log allocates `log_seq` under the colony's fence row,
   held to commit, so a reader that has seen `n` never later finds a row below `n`. A PostgreSQL sequence is never a
   read cursor.
5. **One authority at a time** (R5). A domain is written either by its JetStream writers or by ants-server, never both:
   the cutover fences the old writers first and seals the source after ([Cutover](#cutover-backfill-verify-seal-and-rollback)).
6. **One writer per SQLite database** (R6). One ants-server process holds the write connection; keepers, daemons and
   the CLI are its clients. There are no `Asker::local` writes after the tasks cutover.
7. **Commit before acknowledge.** An effect is acknowledged (a JetStream ack, an HTTP 2xx, a "sent" mark) only after its
   transaction commits with full durability. Effects leave through the transactional outbox, never directly.
8. **Exactly once where it was once.** Deduplication is a permanent unique key (envelope id, task request id, sense
   `(sense_id, idx)`, outbox `msg_id`), because JetStream's duplicate window is 2 minutes to 24 hours.
9. **`stored_at` in nanoseconds** (sense judges credential expiry and revocation at it). It is an `INTEGER` / `BIGINT`
   of nanoseconds since the epoch, assigned by ants-server in the transaction, never decreasing within a domain log;
   backfill copies the stream timestamp exactly.
10. **Refuse, never reset.** A database with an unknown schema, a foreign product or incarnation, or an engine below
    its floor is refused with an error naming the fix; nothing is erased, reset or migrated in place.
11. **Offline delivery holds.** Leaf store-and-forward (`ANTS_OUT` to `ANTS_IN`) and the sense cache outbox keep
    working; what they hold reaches SQL on reconnect, idempotently.

## Where it runs

```
 CLI, ants chat, web ──HTTPS + SSE (ants-jbg)──┐
 daemons (ants, keepers' clients) ─HTTPS───────┤
                                               ▼
                                         ants-server ── SQLx ──► SQLite 3.54+ (WAL, FULL)  or  PostgreSQL 19
                                           │   ▲
                       outbox relay ───────┘   └──── intake: bus ingester (acks after commit)
                           │                              ▲
                           ▼                              │
                  JetStream (transport only)  ◄── leaf ANTS_OUT → ANTS_IN, daemon publishes
```

- **ants-server** is the only process that opens the authoritative database. It hosts the domain writers (the task
  keeper's write transaction, the trail store, the sense log, messaging intake, delivery state, directories), the
  outbox relay and the bus ingester. Hosted, several ants-server replicas share one PostgreSQL cluster; colonies are
  rows, not databases. Local, one ants-server serves one colony on SQLite.
- **JetStream stays** as the delivery transport: per-recipient consumers and acks, the leaf's offline outbox and intake,
  presence and colony heartbeats (memory KV), core-NATS requests, and change notices. Once a domain is fenced and has
  soaked, its streams shrink to a transport `max_age` (the delivery window, not the record).
- **Anthub's planes stay Anthub's.** `ANTS_FORGE` and `ants_forge_state` are written by the forge and read by the
  keeper as input; only the keeper's own cursors and ledger move to SQL ([Tasks](#tasks)).
- **Daemons open no database of the server's.** The 10 MB idle budget of a daemon is unaffected: it reaches its runs,
  attempts and sense through ants-server and keeps only caches locally.

## Engines

### SQLite

- **Floor and pin.** The floor is the SQLite the pinned driver bundles, and startup refuses anything older
  (`sqlite_version()`). One `libsqlite3-sys` serves the workspace (`links = "sqlite3"`), so rusqlite and sqlx-sqlite
  must resolve to the same one. At main 53df6994f the lock has rusqlite 0.43.0 on libsqlite3-sys 0.40.0, which bundles
  **SQLite 3.54.1**; sqlx-sqlite 0.9.1 accepts libsqlite3-sys `>=0.30.1, <0.41.0`, and 0.41.0 is the first to bundle
  3.55.0. So the floor is 3.54.1 until an sqlx-sqlite release accepts 0.41 (published at least 7 days, the cargo
  cooldown); the build moves both crates together then, and CI asserts the exact version either way. Nothing in this
  design needs a 3.55 feature.
- **Durability** (ants-pu8): one write connection, `journal_mode=WAL`, `synchronous=FULL`, `fullfsync=1` and
  `checkpoint_fullfsync=1` (ignored off Darwin), `foreign_keys=ON`, `busy_timeout` 5 s, `BEGIN IMMEDIATE` for every
  write transaction. A small pool of read connections (`query_only=1`). `wal_autocheckpoint` stays default; a
  `PRAGMA wal_checkpoint(PASSIVE)` follows any transaction that wrote more than 4 MiB (trail sessions, attachments).
  `cache_size` is bounded (8 MiB per connection).
- **Runtime.** SQLx on the current-thread tokio runtime; SQLite work runs on SQLx's worker thread, never blocking the
  reactor.

### PostgreSQL 19

- **Floor.** `server_version_num >= 190000` and `< 200000`; a later major needs validation and a release that admits it.
  CI runs 19.x as released.
- **Operator-provided.** ants-server needs one role owning one schema (`ants` by default) in a database the operator
  names; no superuser, no extensions, no cluster-wide settings, no changes to anything outside its schema. Settings it
  wants are per role or per table (`ALTER ROLE ... SET`, table storage parameters), applied only inside its schema. An
  existing database is never modified without the operator's explicit `--create-schema`.
- **Hosted** (ruling A): a PostgreSQL 19 cluster of Ants' own, one synchronous standby, writes suspended while it is
  unavailable ([Backups and recovery](#backups-and-recovery)).
- **Isolation.** The application connects as a non-owner role. Every colony-scoped table has row-level security
  `USING (colony_id = current_setting('ants.colony')::text)` with `FORCE ROW LEVEL SECURITY`, and every transaction
  begins `SET LOCAL ants.colony = $1`, background work included, so transaction pooling cannot leak a setting. Work
  that spans colonies (the relay, retention, the ingester's routing) only *finds* its work across colonies, as a
  separate role `ants_sched` with no write grant, `SELECT` on `colony`, on the outbox's `(colony_id, id,
  published_at_ns)` and on each `expires_at_ns` index, through `FOR SELECT TO ants_sched USING (true)` policies; every
  write it then makes (publishing a row, deleting expired rows) is a transaction per colony as the application role
  under `SET LOCAL`, so no role bypasses row-level security and no write crosses colonies.
- **Isolation level** READ COMMITTED; the fence row and unique keys give the serialization each domain needs, so no
  SERIALIZABLE retry storms.
- **Churn.** High-update tables (`trail_session`, `task_head`, `task_queue`, `attempt`, `outbox`, `read_mark`) set
  `fillfactor` 70-80 and per-table autovacuum scale factors; append-only logs keep `fillfactor` 100 with BRIN on
  `stored_at_ns`. PostgreSQL 19's autovacuum changes and optional `REPACK CONCURRENTLY` are evaluated in ants-nf1 and
  documented for operators, never run by ants-server on its own.

### SQLx

Default features off; `runtime-tokio`, `tls-rustls` (TLS stays on rustls), `sqlite` (bundled) and `postgres`. No
`migrate` feature (schemas are canonical files, below) and no `macros` (they need a database or offline query data at
build time). Queries are plain `sqlx::query` with binds, in one module per domain, each with a test on both engines.
`cargo deny` must pass the added licenses.

## Schemas, the marker and refusing

- **Canonical files per domain.** `crates/ants-server/schema/<engine>/<domain>.sql` for `sqlite` and `postgres`, with
  the domains `core` (marker, colonies, generations, outbox, cutover records), `trails`, `sense`, `tasks`, `messaging`,
  `delivery` and `directories`. Each file holds the domain's `CREATE TABLE` and `CREATE INDEX` statements as they are
  now. Before 1.0 a change edits the definition in place; there are no `ALTER` files and no migration history.
- **Portable first.** Both engines' files declare the same tables, columns in the same order, the same keys and
  uniqueness. Types map one to one: `INTEGER`↔`BIGINT`, `BLOB`↔`bytea`, `TEXT`↔`text`, booleans as `INTEGER` 0/1 on
  both. Engine-only indexes or storage parameters are allowed where measured (a query plan or workload test in the PR),
  and never change results. A test applies both files and compares their catalogs (tables, ordered column types,
  primary and unique keys, foreign keys); any difference fails.
- **Fingerprint.** Each domain's fingerprint is the SHA-256 of its canonical catalog description (that comparison's
  output, not the file text), identical on both engines. The schema fingerprint is the SHA-256 of the domains' in
  order.
- **The marker.** `schema_marker`, one row: `product` (`ants`), `format` (1), `fingerprint`, per-domain fingerprints,
  `incarnation` (a ULID set when the database is created, new on every import), `engine`, `created_at_ns`. ants-server
  opens a database only when the product, format and fingerprint equal its own; otherwise it refuses with the error
  naming `ants-server db export`, then a fresh `ants-server db init`, `import` and `verify`. An empty database is
  initialized only by `ants-server db init`, never implicitly.
- **A schema change** is: export with the old binary, `init` with the new, import, verify, start. The transfer format
  (below) carries typed rows, so a column added with a default, or dropped, is handled by the importer's per-table
  mapping in the new release; anything else is refused at import.

## Common machinery

### Colonies and the fence

- `colony(colony_id PK, name, generation INTEGER, epoch INTEGER, state, writes INTEGER, created_at_ns)`; `generation` fences writers
  and is raised by every move or restore of the database placement, `epoch` by a restore only
  (`colony-move-restore.md`, #413). `colony_id` is the colony's id (local installs have exactly
  one row). Every other table's primary key starts with `colony_id`, every foreign key includes
  it, and every query binds it.
- **Fence.** Every mutation's first statement is `UPDATE colony SET writes = writes + 1 WHERE colony_id = $1 AND
  generation = $2 AND state = 'active'`, which must match exactly one row and holds that row's lock to commit; zero
  rows aborts with `Fenced` and the client re-reads the generation. A move or restore (ants-pgd) takes the same row
  to raise `generation`. This is the race robbie reproduced and closed on both engines. On SQLite the single writer
  already serializes; the statement still checks the generation.
- Because the fence serializes a colony's mutations, it also orders them: `log_seq` allocated under it follows commit
  order (invariant 4). ants-hcl measures the fence under busy colonies; if it limits throughput, writers take the row
  `FOR SHARE` and the mover `FOR UPDATE`, with `log_seq` then allocated under a per-domain head row (`domain_head`,
  `FOR UPDATE`) instead. The cursor contract below does not change either way.

### One database, domains as groups

All domains live in one database (one SQLite file, one PostgreSQL schema). A domain is a group of tables with its own
schema file, log, writers and cutover, not a separate store: a transaction may span domains where one effect needs it
(a reply stored in messaging with its attempt mark in delivery and their outbox rows), and foreign keys may cross
domains that cut over together.

### Domain logs, revisions and cursors

- Each domain has a log: `log_seq` from `domain_head(colony_id, domain, last_seq)`, incremented in the transaction.
  Append-only domains (sense events, the task log, messages) key their rows by it; domains of rows changed in place
  (trail runs, delivery marks, directories) stamp each row with `rev`, the `log_seq` of its last write, and record each
  write's key in the log table (`<domain>_log(log_seq, table, key, op, stored_at_ns)`), which is what readers follow.
- **`rev` replaces the KV revision**: compare-and-set is `UPDATE ... WHERE key = $k AND rev = $expected`, and because
  every row of a domain shares one sequence, comparing two rows' `rev` orders their writes as the bucket's revisions do
  today (a withdrawal against a start mark, [Delivery](#delivery)).
- **A domain may have more than one head.** A log whose `log_seq` mirrors a source stream counts only that stream's
  records, so it stays gapless past the cutover: the task log (tasks, milestones, focus: `ants_tasks`) and the message
  log (`ANTS`) are each one head; the same domain's other tables (boards, settings, the queue, forge cursors; marks,
  reactions, owners) take their `rev` from a second head of the domain.
- **Backfill keeps sequences.** A domain whose stream sequences are stored in records or named on the wire keeps them
  as `log_seq`, gaps included, and continues from `cutover.last_seq + 1`, the source's last stream sequence, not the
  largest imported `log_seq` (a relayed message quarantined at the end still holds its sequence): the `ANTS` sequence for messaging, the
  `ants_tasks` sequence for tasks (fences, `graph_seq`, `priority_seq`, wait revisions, focus and milestone sequences
  are those numbers). Domains whose revisions are only compare-and-set tokens start a fresh log and bump the
  incarnation, so clients re-read before writing.
- **A cursor is `<epoch>.<log_seq>`** per colony and domain. The ants-jbg event stream uses it as `Last-Event-ID`;
  a reader catching up asks for rows `log_seq > n`. A cursor of another epoch (after a restore; a move keeps the
  epoch) answers `resync_required`, and the reader takes a snapshot ([ants-pgd](#backups-and-recovery)).
- JetStream sequences that are ids today (`ReadMarker.below`, `attempt_key`, `mention_key`, `DeadLetter.stream_seq`,
  `SummaryRequest.upto`, `ThreadSummary.upto`, the queue's positions) become `log_seq` values of the messaging log
  (ants-v4p); backfill keeps them equal.

### The transactional outbox

One table for every domain, after the accounts service's ([accounts.md](accounts.md#data-model-accountsdb-and-unified-namespace)):

`outbox(colony_id, id INTEGER, domain, head, log_seq, lane, subject TEXT, msg_id TEXT, headers BLOB, payload BLOB, generation,
created_at_ns, published_at_ns NULL, PRIMARY KEY (colony_id, id), UNIQUE (colony_id, msg_id))`, with a partial index
`WHERE published_at_ns IS NULL`.

- A domain transaction writes its rows and its outbox rows together. After commit the relay publishes each row with
  `Nats-Msg-Id = msg_id` (`<domain>:<colony>:<head>:<log_seq>:<lane>`, `lane` naming the target: the read cache, a
  notice, a delivery; unique per write, so a row rewritten in place gets a new id and a later update is never taken for
  a duplicate of an earlier one, and stable across a move, so the new placement's republish deduplicates), headers
  `Ants-Log-Seq` and `Ants-Generation`, and
  sets `published_at_ns` only after the JetStream ack.
- **The relay** is one task per ants-server, woken in process by commits and, hosted, by `LISTEN`/`NOTIFY` across
  replicas, with a sweep of the partial index every 10 s; bounded workers take rows `FOR UPDATE SKIP LOCKED` on
  PostgreSQL, in `(colony_id, id)` order, fair across colonies. No per-colony task, timer or poll.
- **Order.** Within a colony and domain, rows publish in `id` order; a failed publish stops that colony-domain's lane
  until it succeeds, so subscribers see notices in commit order.
- **Past the duplicate window.** A crash between publish and `published_at_ns` republishes; inside JetStream's window
  the stream drops it, outside it the consumer's permanent key does (the attempt table keyed by message id, the
  sense index, the task request id).
- **Generation check.** The relay drops (marks `superseded`) rows of an older generation than the colony's current
  one: after a move, the new placement republishes what it owns (ants-pgd).
- Published rows are deleted after 7 days in batches.

### Read caches during the transition

Readers move to the ants-jbg API and event stream on their own schedule (the CLI, ants chat, the web client's
`for_web` direct gets, daemons' ordered consumers, `ants doctor`). Until a domain's readers have all moved, its outbox
also republishes each write to the domain's old KV bucket as a **read cache**, under the same keys and payloads, with an
`Ants-Log-Seq` header; only ants-server's credentials write it, and readers that relied on the KV revision use the
header. Deletions (retention, `ants trail rm`) publish deletes through the outbox too, so the cache keeps no stale rows.

- **The cache is the source, kept exact.** The relay publishes a domain's cache rows in `log_seq` order; for a log that
  mirrors its source (`ants_tasks`) each publish carries `Nats-Expected-Last-Subject-Sequence` of the key and
  `Nats-Expected-Last-Sequence = log_seq - 1`, so the bucket's stream sequence equals `log_seq` or the lane stops and
  `ants doctor` reports it. Past the cutover the source therefore holds exactly the SQL writes, and a rollback only
  drains and verifies it ([Rollback](#cutover-backfill-verify-seal-and-rollback)); no reverse transfer can write a
  record twice.
- A domain's read cache is removed once no reader uses it; until then its source is never sealed.

### The bus ingester

Writers that publish on the bus rather than call ants-server (daemon replies, leaf intake after an outage, webhooks)
reach SQL through the ingester: a durable consumer per intake stream, batched transactions, ack after commit. It takes
the sender from the subject token, inserts by the record's permanent id, treats an identical repeat as done and a
repeat with different bytes as a conflict kept in the domain's quarantine table, never overwriting. Its lag (oldest
unacked intake age) is a metric and an `ants doctor` check: an ingester that stalls leaves messages sent but not stored
(R9).

### Writer rules

The server checks the writer of each row from the authenticated principal: an ant (its credentials), a human (a
device of that human), a host (a machine's host credentials), a keeper or the server itself. Each domain's tables
below name their rule. The rules are today's NATS key scopes made explicit:

| Rule | Who may insert or change the row |
|---|---|
| `self` | the principal named by the row's owner column (`ant`, `conductor`, `writer`, `voter`, `human`) |
| `human` | any human of the colony |
| `host` | the machine named by the row's `machine` |
| `keeper` | only the task keeper's write path inside ants-server |
| `server` | only ants-server itself (ingester, relay, retention) |

A row whose owner column does not match its writer is refused with `NotYours`; reads are checked the same way against
today's read scopes (humans read all; ants read what the stores table grants them).

### Retention

Each table with an expiry has `expires_at_ns` and an index on it; a retention task per ants-server deletes expired rows
in batches of 1,000 across colonies. The expiries are today's, pending D2: messages, notes, channel posts, timeline and
attachments 30 days; reactions, owners and links 30 days; trail runs 37 days after their last write; a conductor's map
moves and credits 91 days; attempts and harness sessions 30 days; webhook and schedule marks 7 days; sense, tasks,
boards, saved trails, tips, ratings, humans' map marks and the directories kept. A D2 ruling changes these numbers, not
the tables.

## Domains

Each domain lists its tables (primary keys first, `colony_id` omitted from the lists but leading every key), writer
rules, write path, retention, the JetStream source its backfill reads, and its verification. Payload columns named
`raw` hold the record's stored bytes exactly.

### Trails

First to move, with sense (ants-nf1). Task ants-xcc.

| Table | Key | Rule | Replaces |
|---|---|---|---|
| `trail_run` (header: route, owner, origin, limits, state, result, spend, grants, navigation; `raw`) | `run` | `self` (conductor) | `ants_trail_runs` `<c>.<run>` |
| `trail_session` (`raw`, the record; `dump_sha256`, `pending`, `anew`, `changes`) | `run` | `self` | `<c>.<run>.session`, latest only |
| `trail_dump` (`raw`, the dumped state, up to 768 KiB) | `run, sha256` | `self` | `<c>.<run>.dump.<sha256>`, only the one the session names |
| `trail_call` (`function`, `args`, `answer`, `raw`) | `run, call` | `self` | `<c>.<run>.call.<n>` |
| `trail_step` (`thread`, `to`, `run_thread`, `label`) | `thread`; index `run_thread` | `self` | `<c>.steps.<t>`, `<c>.on.<rt>.<t>` |
| `trail_answering` (`conductor`, `run`, `call`, `runs`) | `ant, thread` | `self` | `<a>.answering.<t>` |
| `saved_trail` (`raw`, `script`, `saved_by`, `saved_at_ns`) + `saved_trail_log` | `name`; log `name, log_seq` | `human`, or an ant creating, replacing or deleting its own by revision | `ants_trails` |
| `trail_tip`, `trail_tip_vote`, `trail_tip_retired` | `trail, writer, id`; `trail, voter, writer, id` | `self`; retired: `human` | `ants_trail_tips` |
| `trail_rating` | `trail, conductor, run` | `self` | `ants_trail_ratings` |
| `trail_map_move`, `trail_map_credit`, `trail_map_mark`, `trail_place_retired` | `conductor, run, leg`; `conductor, run, source`; `edge`; `place` | `self`; `human` for human credits, marks, retirements | `ants_trail_map` |

- **Saving a trail** from a run is one transaction: the saver owns the name (or it is free) and `saved_from` names
  the saver's own finished run, today's two checks in the signer's keeper (`crates/ants-daemon/src/trail/keeper.rs:46-60`).
  `ants trail rm` deletes the trail, its tips and its ratings in one transaction; its map rows stay, filtered on read
  as today. Scripts are stored byte-exact: `script_sha256` joins saved trails, tips and ratings.
- Machine-local trails (`~/.ants/trails/*.py`) stay files; a run of one keeps the script inline in its leg, as today.
- **Runs index** becomes `WHERE state NOT IN ('done','failed')` on `trail_run`, indexed on `(conductor, state)`.
- **Write path.** A conductor's daemon calls ants-server. "Store the call not sent, publish, mark sent"
  (`crates/ants-daemon/src/trail/answers.rs:283-298`) becomes one transaction writing the call's state and its step's
  outbox row; the relay sends the step. An answer is acknowledged only after its `trail_call` row commits
  (trails.md:75). `trail_session` is replaced in place each time the run pauses, so the latest valid session is the
  only one kept (ants-dvz); a session that fails to decode fails the run with its state kept (trails.md:76). As
  ants-dvz stores it, the record names its dumped state by SHA-256 and the state is a row of its own: a new state
  inserts its `trail_dump` row, replaces the record and deletes the dump the record named before, in one transaction,
  so a record never names a missing dump and a record put as only its calls changed rewrites no state. ants-dvz's
  re-put of a dump a day after it was put (a KV TTL concern) has no SQL counterpart: dumps expire with their run.
- **Republished reads.** The web's republished `ants.kv.ants_trail_runs.<key>` becomes the ants-jbg event stream of the
  trails log.
- **Retention.** Run rows (`trail_dump` included) expire 37 days after the run's last write (`expires_at_ns` moved forward on each write); a
  running run's never expire. Expiring map rows write log rows like any delete, so followers drop the edge (today a
  TTL expiry sends no event and readers rescan every 300 s). Conductor map entries 91 days; the rest kept.
- **Backfill.** Each key read as its last message that is not a relay (`DirectKv::past_relays`), never the raw last
  message. Saved trails with their history, tips, votes, retirements, ratings and the map, from the KV streams in
  stream order. **Runs in flight are drained, not migrated (D4):** the cutover waits until no run of the colony is
  `running` or `waiting` (bounded by the operator; runs still open after it are stopped with their state kept in the
  old bucket and listed), and finished runs of the last 37 days are copied for reading. A session record copies with the one dump it names,
  read past relays like the record and checked against its SHA-256; older dumps of the run are not copied. A record
  whose dump is missing or does not match is copied without it and listed, as the daemon leaves such a run
  unrestored. A record still holding its state inline (put by a daemon up to 0.17.0) is a cutover precondition
  failure: by then the 37-day expiry has removed them, and the cutover lists any left.
- **Verify.** Counts and key sets per kind; `raw` equal to the KV payloads, each `trail_dump` row's SHA-256 equal to its key; for every map edge, the folded `TrailMap`
  equal before and after; `find_trails` rankings over a fixed seed equal before and after.

### Sense

First to move, with trails. Task ants-50m.

| Table | Key | Rule |
|---|---|---|
| `sense_event` (`sense_id`, `idx`, `stored_at_ns`, `sha256`, `kind`, `ant`, `raw`) | `sense_id, idx` | `self`: the serving daemon's ant, with host credentials of its machine |
| `sense_log_head` (`sense_id`, `idx`, `sha256`, `log_seq`) | `sense_id` | `server` |
| `sense_quarantine` (`source_seq`, `subject`, `raw`, `why`) | `source_seq` | `server` |

- **Append** is a compare-and-set: the request carries the expected last `(idx, sha256)`; the transaction checks it
  against `sense_log_head`, inserts `idx + 1` with the server's `stored_at_ns`, and updates the head. A mismatch
  answers `AppendError::Conflict` (today's `crates/ants-daemon/src/sense/log.rs:197`), and the writer catches up.
- **The event table is its own outbox for notices**: `sense.changed.<id>` with `Nats-Msg-Id = sense:<id>:<idx>`;
  readers never depend on the notice and catch up by `idx`.
- **`stored_at` is the server's commit time.** Expiry and revocation are judged at it; the daemon's local clock
  (`crates/ants-sense/src/log/ant.rs:238`) no longer sets it. The server never re-signs or rewrites an event, and
  clients still verify the chain; the server is trusted for storage, not for the chain.
- **Offline first stays.** Reads and writes continue from the local cache and its outbox with the server down
  (operations spec); the cache outbox drains to ants-server instead of the stream.
- **Cursor.** `Position` and `Built` move from the stream sequence to the per-identity `idx`.
- **Stays local** on each node: `cache.db` (rebuildable), its outbox (store-and-forward, op id in the event data,
  deleted when read back), the pending marker, and the `seen` mark in `chain.json`. The `seen` mark must stay outside
  the authoritative database, or restoring an old backup would look clean (R8).
- **Private data.** Only the serving daemon's ant reads or appends its sense id, and humans through `ants ant memories`
  and `ants ant export`; ants-server stores the log but serves it to no one else (sense.md:31-33, reworded by
  ants-s2q).
- **Verification reads revocations** from the directories domain once it has moved (ants-rex); until then, from
  `ants_devices`.
- **Fence before backfill.** A cache refuses to rebuild while its outbox has writes pending
  (`crates/ants-sense/src/cache.rs:190-192`), so the fence waits until each node's outbox has drained to the
  stream; a node offline past the fence drains to ants-server after, keyed by its operation id, which the append
  treats as an identical repeat.
- **Backfill.** Copy every `ANTS_SENSE` message in stream order: payload bytes, the stream timestamp as
  `stored_at_ns`, the stream sequence kept as `source_seq`. Messages that are not events, or relayed, go to quarantine;
  nothing is dropped.
- Live `sense_task` claim tokens are stream sequences; they lapse at the cutover (claims are re-taken), which ants-qyj
  removing `sense_task` makes moot.
- `ants ant export` keeps its `log.jsonl` format; import verifies it as today.
- **Verify.** Per identity: count, first and last `idx`, each row's SHA-256 equal to the stream payload's, the full
  chain re-verified with the same verifier, and each identity's `ChainStatus` the same before and after, breaks that
  already exist included. The incarnation change rebuilds every cache: the cutover staggers daemon restarts so the
  revocation lookups do not storm (R7).

### Tasks

After the keeper runs apart from the signer (ants-292.6). Task ants-njp.

| Table | Key | Rule |
|---|---|---|
| `task_log` (`task`, `rev`, `request` UNIQUE NULL, `by`, `at_ns`, `fence`, `raw` = the stored `TaskRecord`) | `log_seq`; UNIQUE `task, rev` | `keeper` |
| `task_head` (`task`, `log_seq`, `state`, `assignee`, `raw` = the folded task) | `task` | `keeper`, same transaction |
| `milestone_log`, `milestone_head` (today's `_m.*` keys in `ants_tasks`) | as tasks | `keeper` |
| `board`, `board_log` | `prefix`; `prefix, log_seq` | `human` by revision |
| `task_queue` (`holder`, `task`, `reason`, `priority`, …) | `holder, task` | `keeper`; rebuilt by `repair()` |
| `job`, `job_log` (planned, [jobs.md](jobs.md#the-record); from the `ants_jobs` bucket where it exists) | `job`; `log_seq` | `keeper`, an end and the wait it fires in one transaction |
| `forge_cursor` (`source`, `seq`) | `source` | `keeper` |
| `blocker_ledger` (`recipient`, batch and receipts as rows) | `recipient, …` | `keeper` |
| `colony_settings`, `colony_settings_log` | `colony`; `log_seq` | `human` by revision |

- **Sequences stay.** Fences, `graph_seq`, `priority_seq`, wait revisions, `close_seq`, milestone and focus
  sequences are `ants_tasks` stream sequences stored in records, wake ids and requests in flight; backfill keeps them
  as `log_seq`, so live attempts pass `check_fence` across the cutover. Milestones and focus share the task log and
  its one order.
- **One keeper writes.** The keeper's write transaction (read head, `Task::apply`, check the request id, insert the log
  row, upsert the head, update the queue, add the outbox rows) replaces `DirectKv::append`'s compare-and-set and its
  ten tries. A request id already in `task_log` (UNIQUE on `request, by`) answers from the stored record, permanently, replacing
  the `REMEMBERED` window and the 1024-entry cache. Time is the transaction's, never a keeper host's clock. The queue
  is updated in the same transaction as the log, so the order today's blind writes keep (delete waiting, put in plan
  order, delete holding) is no longer needed: readers see the whole change at once.
- **No local keeper.** A daemon without credentials keeping the log itself (`Keeping::local`) ends with tasks on
  ants-server; ants-s2q rewords docs/spec/tasks accordingly.
- **Forge.** Applying a forge event, advancing `forge_cursor` and adding the notice's outbox row is one transaction,
  then the ack: the manual publish-then-cursor ordering ends. `ants_forge_state` stays in KV, written by the forge;
  the wait engine's read of it stays a cross-store read, at-least-once as today. Forge time, read
  today from the stream's server clock, comes from the transaction's `stored_at_ns`.
- **Read caches until ants-jbg serves readers.** The outbox republishes each log row to `ants_tasks` and
  `ants_task_queue` as read caches (`Ants-Log-Seq` header), so daemons' ordered consumers and the web keep working
  through the transition; `ants_tasks` stays sequence-exact ([Read caches](#read-caches-during-the-transition)), the
  queue, a projection, is not. Once readers use the ants-jbg stream, those buckets go.
- **No signatures** on task bytes and no chain; `AdminProof` is verified and dropped, as today (D5 open).
- **Backfill.** `ants_tasks` from stream sequence 1 (deletes and purges are denied, so nothing is missing), relayed
  messages skipped into quarantine, inserted in stream order keeping bytes; boards and settings with their history;
  forge cursors and the ledger. `task_queue` is rebuilt by `repair()`, not copied.
- **Verify.** Per-task counts and last revisions; the set of request ids; `raw` equal to the payloads; every task's
  events replayed through `Task::apply` reproduce each stored snapshot (the strongest check without a chain); the
  rebuilt queue equal to the old bucket's current values.

### Messaging

After the wire change (ants-v4p). Task ants-rs9.

| Table | Key | Rule |
|---|---|---|
| `message` (`id` = envelope id UNIQUE, `kind`: inbox, note, chan, timeline, approval, dead, admin; `to`, `from` (subject token), `thread`, `stored_at_ns`, `raw`) | `log_seq` | `server` (intake) for the sender the subject names |
| `message_quarantine` | `source_seq` | `server` |
| `attachment` (`handle`, `name`, `mime`, `size`, `sha256`) and `attachment_chunk` (`n`, `raw` ≤ 128 KiB) | `id`; `id, n` | the carrying message's sender |
| `thread_owner` (first writer wins: insert if absent) | `thread, recipient` | `self` |
| `thread_meta` (title, summary, done, done marks) | `thread, kind` | as today's `ants_threads` keys |
| `thread_mark`, `thread_reminder` (per human, and an assistant's for its human) | `human, …` | `self`, assistant while granted |
| `read_mark` (`below` as `log_seq`, `read`, `unread`; channel marks) | `human, scope` | `self` |
| `reaction` | `reactor, message, reaction` | `self` |
| `notify_pref`, `notice_held` | `human` | `self` |
| `chain` (`escalate_to`) | `ant` | `host` |
| `link` (verified handoffs) | `from, thread, to` | `self` |

- **"Sent means stored" becomes committed.** Clients send through ants-server over HTTPS (ants-jbg), which answers
  after commit. Daemons and leaf nodes keep publishing on the bus: their subjects are captured by an **intake stream**
  (the subjects `ANTS` captures today, short `max_age`), the ingester commits each message, and the outbox publishes it
  for delivery on the recipient's delivery subject with `Ants-Log-Seq`. Recipients consume deliveries, so every
  delivered message already has its `log_seq` and is stored before anyone acts on it. ants-rs9 and ants-v4p settle the
  subject names and permissions; this design fixes only the order: intake, commit, deliver.
- **The sender** of a stored row is the authenticated principal (the subject token on the bus, the session on
  HTTPS), never a payload field.
- **Thread reads** use an index on `(thread, log_seq)`, replacing today's time-window scans; a channel's turn budget
  keeps its compare-and-set as a check of the channel's last `log_seq` inside the transaction.
- **Idempotent intake** by envelope id, permanent rather than the 24-hour window; a message from a leaf's outbox that
  arrives late keeps `ThreadOrigin`'s first-post rule by its envelope's time, as today.
- **Clone histories** (JSONL beside a clone) stay outside; verify never assumes the server holds a thread's whole
  history.
- **Sealed bytes** are stored and delivered as received.
- **Attachments** stay inline in the database, in their own table (8 MiB × 8 per message is within both engines'
  limits); chunks are written before the message that names them is accepted, and their digests are checked against
  the handle.
- **Dead letters** stay delivery records (`kind = dead`) carrying the original's `log_seq`.
- **Backfill.** `ANTS` in stream order, keeping the stream sequence as `log_seq`, the stream timestamp as
  `stored_at_ns` and the subject's sender; the object store's chunks; the KV buckets above with their histories. The
  node-local `answered`, `unsent`, `given` and `buried` files come with [Delivery](#delivery).
- **Verify.** Counts per subject class and the id sets; `raw` equal to the stream payloads; admin proofs and signed
  records re-checked; chunk digests against handles; read marks resolving to the same messages before and after.

### Delivery

Task ants-isx. State that lets a standby daemon on another machine take over.

| Table | Key | Rule |
|---|---|---|
| `attempt` (started, reply recorded, reply stored, acked; saved reply `raw`) | `ant, message` | `self` |
| `message_mark`, `withdrawal`, `unserved`, `wake_mark` | as today's `ants_attempts` keys | `self`; withdrawal by an assistant for its human |
| `harness_session` (ACP session, harness, directory, spend, escalation, narrowing, origin) | `ant, thread` | `self` |
| `channel_seen`, `mention_mark` | `ant, …` | `self` |
| `mcp_ask`, `mcp_reply` (today's `<home>/mcp.json`) | `ant, id` | `self` |
| `webhook_event`, `schedule_firing` | `webhook, hash`; `schedule, unix_time` | `server` |

- **The queue stays JetStream.** Per-ant consumers (`inbox-<ant>`, `chan-<ant>`, `notify-<human>`) keep the ack
  floor, delivery counts, ack deadlines and `MAX_DELIVER`; they now read the delivery subjects the outbox publishes.
  SQL holds the marks that make redelivery safe, not the queue. Consumer state is not backfilled: messages in flight at
  the fence are redelivered, which the attempt and message marks absorb, so marks are imported before consumers move.
- **Acking after effects is one transaction.** The reply (messaging), its attempt mark (delivery) and their outbox
  rows commit together, then the daemon acks; today's order (reply recorded in the marker before it is stored) becomes
  atomic. Dead letters are unique per message id, permanently.
- **Orders kept by `rev`.** An assisted withdrawal counts only if its `rev` is lower than the start mark's, as with
  KV revisions today (`crates/ants-daemon/src/delivery/attempts.rs:174-196`); a Finished mark suppresses a message only if its server `stored_at_ns`
  is later than the message's. An attempt counts only if it names the envelope id, not only the sequence.
- **Heard places** (`Heard.posts`, `Heard.dones`, today in the identity record) move to `channel_seen` in this domain,
  so a domain's rollback cannot leave them behind.
- The attempt order is kept: started, reply recorded, reply stored, acked. Keying `attempt` by message id catches a
  delivery the relay repeats past the duplicate window.
- Machine-local notes (`answered`, `unsent`, `given`, `buried`) stay on each node: they exist for a hub out of reach,
  which a server does not change.
- `<home>/worktrees.json` and `largest.json` stay node-local caches.
- **Backfill** from `ants_attempts`, `ants_sessions`, `ants_webhooks` and, per node with its daemon stopped, the local
  files. **Verify** key sets and values; a daemon restarted on another machine resumes a test thread's session.

### Directories

Task ants-rex. Revocations move first, because sense verification reads them.

| Table | Key | Rule |
|---|---|---|
| `human` (+ assistant grant, consent records `raw`) | `human` | `self` |
| `device` (user JWT binding the xkey, `raw`) and `revocation` | `human, device`; `key` | `self`; revocations by `ants auth revoke`/`push` (human with the account's authority) |
| `assistant_record` | `assistant` | `host` of its daemon |
| `channel` | `channel` | `human`; members via the channel manager |
| `team_directory` + `team_directory_log` | `log_seq` | `human` by revision; leads through the keeper |
| `identity` (id, born, avatar, color, prompts, moved, cloned_from, sense; `raw`; `heard` kept in `channel_seen`) | `ant` | `host` of the serving daemon, create if absent |
| `identity_growth` | `sense_id` | `human` |
| `shared_settings` (`raw`, signed) | `ant` | `host`; served only when signed for the current incarnation |
| `machine`, `admin_outcome`, `held_orders` | `machine`; `machine, ant, id` | `host` (its own) |

- **The team directory** stays one document under compare-and-set (`rev`), so every write still checks the whole
  forest (one team per member, no cycles, a lead is a direct member, names do not collide); the order of teams and
  members is the document's. Only the signer's team-keeper path writes it, as today.
- **Shared settings are re-signed.** Today a signature binds the KV stream sequence and the bucket incarnation
  (`crates/ants-proto/src/shared.rs:57-96`); after the cutover it binds the row's `rev` and the new incarnation, so every record is
  re-signed by its host at the cutover (a record restored from elsewhere still fails, as intended). This changes what
  the signed `sequence` means; ants-s2q carries it to the spec.
- **Revoking an identity** keeps its growth and deletes the identity in one transaction (today two writes,
  `crates/ants-daemon/src/profile/identity.rs:71-90`).
- **Accounts.** ants-server reads the accounts directory (`ANTS_ACCOUNTS`) as the signer does today; it is not the
  accounts writer, which stays the accounts service. `accounts.db`, `signer.db` and `operator.db` stay host-local
  SQLite (their single-writer lock and key locality), outside this design.
- Create-if-absent and first-writer-wins semantics are unique keys and `INSERT ... ON CONFLICT DO NOTHING`.
- The `_incarnation` marker becomes `schema_marker.incarnation`; shared settings signed for another incarnation are not
  served, as today.
- **Stays on the bus:** `ants_colony` and `ants_presence` (memory, 30 s heartbeats): liveness is not truth, and a
  heartbeat every 10 s per daemon does not belong in a durable log.
- **Verify** key sets, `raw` equal, every signed record's signature re-checked, the team directory's rules re-checked.

## Cutover, backfill, verify, seal and rollback

One procedure, run per domain in the [build order](#build-order-and-tasks), by the operator with
`ants-server db cutover <domain>` (each step also a subcommand, so a failed step is resumed, not restarted):

1. **Preflight.** ants-server is on the floor engine with the current schema; the domain's tables are empty; the
   source streams are healthy; `ants doctor` is clean; the hub runs with `ants auth`. A hub without authentication
   (docs/auth.md allows one, a single machine among them) has nothing to fence with, so preflight refuses it and names
   `ants auth` as the step before. Prints what will be fenced and the expected counts.
2. **Fence.** The domain's old writers stop: for trails, sense, delivery and directories the daemons and hosts switch
   that domain to ants-server on restart (a release that knows the domain is cut over refuses to write its bucket);
   for tasks, the keeper stops; for messaging, intake switches to the intake stream. The source is then fenced **by
   publish permissions**. Each user JWT carries its own `pub.allow` (`crates/ants-operator/src/auth/claims.rs`, `user_jwt`) and
   the account JWT only empty defaults, so the fence is a credential change, in four steps:
   0. **Fix the cutoff** `T`, in whole seconds, and wait until the clock is past it: an account revocation of `*` at
      `T` revokes every JWT with `iat <= T` ([auth.md](../auth.md)), so nothing issued from here on may carry
      `iat <= T`.
   1. **Re-issue**, with `iat >= T + 1`, every daemon, host, human, signer, leaf and uplink credential, and
      ants-server's, under templates
      whose `pub.allow` no longer grants the source: its subjects (the KV's `$KV.<bucket>.>`, or the stream's), and
      `$JS.API.STREAM.UPDATE.<stream>`, `$JS.API.STREAM.DELETE.<stream>`, `$JS.API.STREAM.PURGE.<stream>` and
      `$JS.API.STREAM.MSG.DELETE.<stream>` (`deny_delete` does not stop deleting the stream, and an update could
      clear the deny flags). **ants-server's** credentials alone keep them, for the read cache, a rollback and the
      stream's later `max_age` change.
   2. **Push** the new credentials, as a new permissions version is rolled out
      ([auth.md](../auth.md#credentials-across-upgrades)): `ants auth push`, then each credential renewed or reissued
      into staged files and installed (a web device's page renews its own).
   3. **Revoke** every user JWT issued at or before `T`: an account revocation of `*` at `T`, pushed. A connection
      holding an old credential is closed and cannot return with it; the new ones, ants-server's among them, stay.

   **Stream sources** store what they move without checking any user's `pub.allow`, so the fence covers them too.
   For messaging, the hub's admission into `ANTS`, `ants_links`, `ants_owners` and `OBJ_ants_files` from `ANTS_IN`
   (per admitted user, [transport.md](../transport.md); `crates/ants-operator/src/node/outbox.rs` `admit_into`, `admit_ant`,
   `member_source`) moves with `ANTS`'s own subjects to the **intake stream**, before the snapshot, so a leaf's
   `ANTS_OUT` backlog delivered after the fence lands in intake and is committed by the ingester, never in the fenced
   source past `cutover.last_seq`. Subjects may not overlap between streams of one account, and each source carries
   its own `start_sequence`, so ants-server makes five stream updates, in order (move steps a to c):
   - **a.** `ANTS` drops its subjects and its admission sources;
   - **b.** `ants_links`, `ants_owners` and `OBJ_ants_files` each drop their admission sources (three updates);
   - **c.** the intake stream takes `ANTS`'s subjects and every admission source, with the same filters, its
     transforms rewritten to intake's subjects, and each source's **floor** as its `start_sequence`: the
     `start_sequence` it was configured with (`member_source`), read from its stream's config before step a. The floor
     cannot be past anything the source has not yet delivered. Neither the last stored message (`ants_links` keeps one
     value per key and daemons put to it directly, `ants_owners` discards repeats, `max_age` empties an idle target)
     nor the source's `lag` (counted on its own filter, and stale or 0 on an idle source) gives such a bound.
     Re-sourcing is bounded by `ANTS_IN`'s `max_age`.

   No `ANTS_IN` entry is skipped; many are sourced again, and the **ingester is idempotent** on them: a message by
   envelope id and an attachment chunk by `(handle, n)` (both already stored are identical repeats), an owner by
   insert-if-absent (first writer wins, as `ants_owners` does), a link only if its record is newer than the row's, so
   an old value never overwrites a newer committed one; and on `(ANTS_IN sequence, target)` as a backstop: the
   ingester keeps, per admission source, a mark of the last `ANTS_IN` sequence it committed (`admission_mark(machine,
   user, target, ants_in_seq)`), and skips an entry at or below it. The messaging ingester starts only once step 3
   (snapshot and import) is done, so the repeats are checked against the imported rows; until then intake holds them.
   A message new to SQL takes the next `log_seq` past `cutover.last_seq`, a repeat none.

   **The window between steps a and c** is bounded, and an overrun **rolls forward**: ants-server makes the five
   updates back to back; past 30 s it neither undoes step a nor leaves the move half done, but keeps retrying the
   remaining updates (each sets a stream's whole config, so a retry is harmless) until step c is done, then stops the
   cutover and rolls back before switch (below). Undoing step a alone would fail on subjects intake already took, and
   would re-add `ANTS`'s sources with no duplicate-free position. A leaf's publish in the window buffers in `ANTS_OUT`.
   A hub-local publisher has no `ANTS_OUT`: `store_acked` (`crates/ants-daemon/src/bus/publish.rs`) gets
   `StreamNotFound` while its `uncaptured()` probe still finds `ANTS`, so the release that ants-rs9 ships before the
   cutover retries such an uncaptured publish with backoff for up to 60 s, then fails it as `Unavailable`, never as
   sent (invariant: "sent" means stored); `ants doctor` reports a move past 30 s.

   **Moving back** (any rollback of messaging) is never from a floor, and runs entirely **under the fence**: no old
   writer holds a credential granting `ANTS`'s subjects until its last step. In order:
   1. intake drops `ANTS`'s subjects and every admission source;
   2. the ingester commits what intake still holds; ants-server then reads `ANTS_IN`'s last sequence `L` and **tops
      up** each source: it reads `ANTS_IN` with the source's filter from its `admission_mark` plus one (or, with no
      mark, its floor) through `L`, and the ingester commits those entries, idempotent as above. Every mark then
      stands at `L`; a repeat the ingester skips advances the mark as a commit does;
   3. `ANTS` takes its subjects back; only ants-server's credential grants them;
   4. the reverse transfer (Rollback) appends to `ANTS`, in `log_seq` order with expected-last-sequence checks, exactly
      the messages past `cutover.last_seq`, so `ANTS`'s sequence stays equal to `log_seq`, and puts to `ants_links`
      (newer only), `ants_owners` (create) and `OBJ_ants_files` what they lack;
   5. each of the four streams takes its admission sources back with `start_sequence` `L + 1`, which is exact: every
      entry up to `L` was committed and transferred, and every later one is sourced once;
   6. only then are publish permissions given back (Rollback).

   No other domain's source is fed by a stream source today; preflight lists every source of a domain's streams and
   refuses one it does not know to move.

   After the fence only ants-server updates those sources, through the **admission request** ([Surfaces](#surfaces)):
   `ants leaf outbox`, enrollment approval and retirement make it instead of updating the streams themselves.

   An offline leaf still holding old credentials is refused when it reconnects, keeps working offline (its
   `ANTS_OUT` and sense cache outbox hold its writes, as during any outage) and delivers them once the operator gives
   that machine its new credentials; a daemon of the new release writes the domain only through ants-server. Domains
   cut over in one window share one re-issue. The stream is not sealed: a sealed JetStream stream refuses every
   message for good and stops applying limits. `deny_delete` and `deny_purge` stay as today.
3. **Snapshot and import.** Read the source in stream order up to its last sequence, recorded as the domain's
   **last included revision** in `cutover(domain, source, last_seq, started_at_ns, manifest_sha256, state)`. Import
   keeping bytes, ids and timestamps; quarantine what does not parse.
4. **Verify** with the domain's checks above and the common ones: `PRAGMA integrity_check` and `foreign_key_check` on
   SQLite, `amcheck` (`bt_index_check`) on PostgreSQL where the operator allows the extension, else a full index scan
   compare; the transfer manifest of the imported tables re-computed after reopening.
5. **Switch.** Mark the domain `serving` in `cutover`; ants-server accepts its writes; held offline writes drain.
6. **Soak.** The fenced source takes only ants-server's writes for 14 days (or until the operator says), then its
   stream shrinks to a transport `max_age`, or, for a KV-only domain whose readers have all moved, is deleted. Sealing,
   if any, is for final retirement only.

**Rollback.**
- *Before step 5*: nothing was written through ants-server. For messaging, whatever reached intake was written by
  leaves: a stop before step 3 still snapshots and imports, and the admission moves back (moving back, above, under
  the fence). Then, in this order, the old writers get their publish permissions back (the fence's cutoff, re-issue,
  push and revocation in reverse: a new cutoff `T'`, templates granting the source again issued after it, then `*` at
  `T'`), they restart, and the domain's tables are dropped.
- *After writes resume*: never by reopening the old stream alone. `ants-server db rollback <domain>` stops the domain's
  writes in SQL, then performs a **verified reverse transfer** of every record committed after the last included
  revision, in `log_seq` order, keeping event ids and signed bytes (sense events verify anywhere because `idx` and
  `prev` do not depend on the store):
  - a domain with a read cache: the relay drains its unpublished cache rows; the source then already holds every
    record, and the transfer appends only those the verify finds missing (none, unless the lane stopped);
  - a domain without one (sense, messaging, delivery): appended to the source with expected-last-sequence checks.
    A mirrored log (`ANTS`) keeps its sequences, as it is gapless past the cutover.

  Deliveries still pending (unpublished outbox rows, unacked attempts) are re-queued on the bus. Then the source is
  verified against the SQL rows by the same checks. For messaging the reverse transfer is step 4 of moving back
  (above), all of it under the fence. Only then, in this order: the new cutoff `T'`, the re-issue of templates
  granting the source again, the revocation of `*` at `T'`, and the old release starts. Caches rebuild on the
  incarnation change.
- *Trails* roll back only their colony-wide tables; runs started on SQL are drained first, as at cutover.

## Transfer format

Used for schema changes, engine moves (SQLite ↔ PostgreSQL, both directions), backups' verification and rollback.

- A directory: `manifest.json` and one file per table, `<domain>.<table>.rows`, each row a length-prefixed CBOR array
  of typed values in column order, rows sorted by primary key.
- `manifest.json`: `{format: 1, product: "ants", schema_fingerprint, incarnation, colony?, created_at_ns, engine,
  engine_version, tables: [{name, columns: [[name, type]...], rows, sha256}]}`, `sha256` over the canonical row bytes
  in key order. `type` is the portable type (`int`, `blob`, `text`, `bool`).
- `export` reads one consistent snapshot (`BEGIN` on SQLite's read connection; `REPEATABLE READ, READ ONLY` on
  PostgreSQL); `import` writes into an empty, freshly initialized database and then recomputes the manifest from the
  reopened database; any difference fails the import and leaves the target for inspection, never the source changed.
- A colony's export (`--colony`) is ants-pgd's unit of move and restore.

## Backups and recovery

- **Local SQLite** (ruling B, ants-nf1.1): `ants-server db backup` takes an online copy (`VACUUM INTO` a temporary
  file, fsync, rename) without stopping writers; a scheduled daily backup by default, keeping 7. Each backup is
  verified: opened read-only, `integrity_check`, marker, manifest recomputed. `ants-server db restore FILE` restores
  into a stopped server after verifying the file. The target is resuming within 4 hours from the last verified backup;
  ants-nf1.1 drills it.
- **Operator PostgreSQL**: the operator's backups and PITR; ants documents what a consistent backup needs (the whole
  schema in one snapshot) and `ants-server db verify` checks a restored copy.
- **Hosted PostgreSQL** (ruling A, B): the cluster of Ants' own, one synchronous standby; when the standby is
  unavailable, affected writes are suspended (`synchronous_commit` waits, the server answers `Unavailable` past a
  bound) rather than acknowledged unprotected. PITR with WAL archiving for the 5-minute site-loss RPO.
- **After any restore** every colony's `generation` and `epoch` are raised, so every cursor answers `resync_required`
  and the outbox's older rows are superseded. A sense log restored behind a daemon's `seen` mark, and not brought
  forward from its signed tail (ants-pgd), is reported as rewritten: correct but loud, and the operator docs say so.
- **Kept outside the tenant database** for ants-pgd: the placement routing table, the security log (revocations,
  removed devices, key rotations, departures), effect receipts by event id, and per-chain heads and signed tails, in
  the recovery store (`colony-move-restore.md`, #413): hosted, Ants'
  control-plane cluster; local, `recovery.db` beside the server's file. It is never in a tenant backup or restore.
  The security log is written before the change it records is applied; receipts around each effect; chain tails
  through the outbox.

## Surfaces

- **ants-server CLI** (name per ants-jbg): `db init`, `db status` (engine, version against floor, marker, per-domain
  cutover state, outbox and ingester lag), `db check` (integrity), `db export`, `db import`, `db verify`, `db backup`,
  `db restore`, `db cutover <domain>` with its steps, `db rollback <domain>`. Each refusal names the command that fixes
  it.
- **Admission request** (ants-rs9): a NATS request on `ants.admission.<machine>`, answered by ants-server in queue
  group `admission`, body `{op: add | drop, user, role, inbox}` (the arguments of today's `member_source`); the answer
  names the source and its start, or the refusal. Humans (`ants leaf outbox [--remove]`, retirement) and the signer's
  approver credentials (enrollment approval) may make it: the messaging cutover's re-issue adds `pub` on
  `ants.admission.*` to the human and signer templates and drops their `$JS.API.STREAM.UPDATE` of the four streams;
  `sub` on `ants.admission.*` is granted to ants-server's credential alone, so nothing else can answer.
  ants-server checks the user against the directory and the role against the same filter table, is idempotent, and
  starts a new source after the last `ANTS_IN` sequence, as `admit_ant` does. Before messaging's cutover the commands
  update the streams as today. `ants doctor` checks that every admitted user of every machine has an active source on
  the intake stream and no admission source is left on the four old streams; docs/transport.md and docs/auth.md
  describe the request with ants-rs9.
- **ants doctor** (ants-3v8), read-only: the engine and version against the floor; the marker matching the release;
  `integrity_check` (SQLite) or the server's own check result (PostgreSQL); outbox lag and the oldest unpublished row;
  ingester lag per intake stream; each domain's cutover state and any source still writable after its switch; backup
  freshness (warn past 26 hours, error past 50) and the last verification's result; sense chain verdicts as today.
- **ants chat and the web client**: no new view. "Sent" means committed; cursors are `<epoch>.<log_seq>` through
  the ants-jbg stream, with `resync_required` handled by a snapshot.
- **MCP tools**: none new; existing tools write through ants-server and may answer `Fenced`, `NotYours` or
  `Unavailable`, which the daemon retries or reports as today's store errors.
- **Admin orders**: none. The database is the server host's, operated there; no order exports, restores or cuts over
  remotely.
- **Docs**: `docs/operations.md` gains the engines and floors, operator-provided PostgreSQL 19 (role, schema, what is
  never touched), backups and restore, PITR and the `seen` mark, and the cutover runbook; `docs/architecture/stores.md`
  is rewritten per domain as each cuts over; `docs/sense.md` names the store. contrib/skills: none.

## CI and tests

- Both engines in CI on every pull request touching ants-server: SQLite bundled, PostgreSQL 19.x in a service
  container. A PostgreSQL test never skips silently: a missing server fails the job.
- Assert `sqlite_version()` and `server_version_num` equal the pinned versions.
- Per domain, on both engines: fresh schema; the writer rules (a `NotYours` per rule); concurrent writers (the fence,
  `log_seq` gap-free and in commit order under 16 concurrent transactions on PostgreSQL); crash recovery (kill the
  server between commit and publish, and between publish and `published_at_ns`; nothing lost, nothing applied twice);
  backfill from a recorded JetStream fixture and verify; the transfer round trip SQLite → PostgreSQL → SQLite byte
  exact with equal manifests; `integrity_check` after import.
- The catalog comparison test of the two engines' schema files.
- Footprint: a daemon's idle budget unchanged (it opens no server database).
- Workload tests where an engine-specific index or parameter is proposed, with the same correctness checks.

## Build order and tasks

All after ants-ww8 (done) and with ants-jbg's server. ants-nf1 is the storage layer (engines, marker, outbox, relay,
ingester, transfer, CI); then the domains in this order, each cut over and soaked before the next starts its cutover:

1. **trails** (ants-xcc) and **sense** (ants-50m), as ants-nf1 names them first; sense verification reads revocations
   from KV until step 5.
2. **tasks** (ants-njp), after the keeper split (ants-292.6).
3. **messaging** (ants-rs9), after the wire change (ants-v4p), with the admission request and the move of the
   admission sources to the intake stream.
4. **delivery** (ants-isx).
5. **directories** (ants-rex), revocations first.

Across them: surfaces and docs (ants-3v8), local backup and restore (ants-nf1.1), SQLite durability (ants-pu8),
capacity and restore drills (ants-hcl), single-colony move and restore (ants-pgd), trail session reduction (ants-dvz),
and the spec lines (ants-s2q).

## Open questions

- D2 (retention) and D5 (AdminProof for audit), for Quang on ants-s2q.
- The fence's cost under busy colonies, and whether the `FOR SHARE` variant is needed (ants-hcl).
- SQLite 3.55 waits on an sqlx-sqlite release accepting libsqlite3-sys 0.41.
- The server's binary name, its HTTP API and event stream, and the delivery subject names, from ants-jbg, ants-rs9 and
  ants-v4p.
- Moving `Heard` out of `AntIdentity` and re-signing shared settings over `rev` change ants-proto records; ants-isx and
  ants-rex carry them with their wire fixtures.
