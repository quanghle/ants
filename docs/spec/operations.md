# Operations

Operators install ants, run the bus and the daemons, keep them current and watch them. This area says what an operator
does and can count on: how a colony is set up on one machine or many, what each machine runs and costs, how upgrades
go, how outside systems feed the colony, and what ants promises about delivery and load. A colony is only as
dependable as the processes under it, and the people running them are often the same people chatting with the ants.

Who may join, and the life of an ant (add, clone, move, export and import, retire), is [colony.md](colony.md); what an
ant does with a message is [messaging.md](messaging.md) and [ants.md](ants.md); the clients are
[clients.md](clients.md); trail runs started by schedules and webhooks are [trails.md](trails.md); tasks a webhook files
are [tasks.md](tasks.md).

## What runs where

- **Independent installs** (planned, quang, 2026-12-16, ants-jbg). A human installs the Rust CLI alone to use
  `ants` and `ants chat` against a running service. The Rust service installs separately. NATS and JetStream stay
  inside the service. Neither the CLI nor the [web client](clients.md#remote-clients) connects to the bus.
- **Work on the machine** (planned, quang, 2026-12-16, ants-jbg). The operator bootstraps the colony and starts
  and restarts the service locally. Only the signer on the account-key machine issues credentials. Worker machines
  run the daemons, harnesses, worktrees and MCP tools, and the built-in runner of [jobs](jobs.md#runner-backends)
  (planned, quang, 2026-12-16, ants-7fe). Each machine updates the software installed there.
  Installing or updating a CLI alone requires no running worker, local bus or account key.
- **During an outage** worker daemons stay on the internal bus for local delivery on leaf machines.
  [Human clients](clients.md#remote-clients) fail writes immediately even there (planned, quang, 2026-12-20,
  ants-jbg.1).
- **The bus.** One NATS server with JetStream is the hub that keeps inboxes and every shared record (quang,
  2026-11-13, ants-bdh; docs/architecture/overview.md). No member can overwrite the stored data by choosing where a
  reply goes (quang, 2026-11-20, ants-h2x92). The service ships with its tested NATS release
  (docs/operations.md, Bundled nats-server).
- **A hub of its own or a shared one.** The hub is either the colony's own NATS server or a cluster someone else runs
  for many colonies, where the colony is one account, keeps its own keys and signer, and the host's operator only
  signs the account ([colony.md](colony.md#a-colony-on-a-hub); quang, 2026-12-10, ants-y8j).
- **Leaf nodes.** A machine may run a small NATS server of its own linked to the hub; its ants keep working while the
  link is down, their messages waiting locally until it returns (docs/transport.md, Store and forward). On a shared
  cluster a leaf node works only where the host allows leaf connections, and never joins the cluster's system
  account; a machine without one connects to the hub directly, with no local store (ants-y8j).
- **Hosted pages.** The service admits the configured origins of the web client over HTTP (planned, quang,
  2026-12-16, ants-jbg). ants-web hosts its own page (quang, 2026-12-10, ants-vxe).
- **Reaching the hub.** Service machines use secure WebSockets, TLS, a private Dev Tunnel or an HTTPS fallback
  bridge for networks that block WebSockets, with no SSH and no inbound public port on the machines (quang, 2026-11-13,
  ants-bdh; docs/transport.md).
- **One daemon per colony on a machine.** The daemon serves every ant of one colony in the machine's config and
  runs its schedules; a machine serving ants of several colonies runs one daemon for each, so colonies never share a
  process (quang, 2026-12-10, ants-y8j). Each ant is served by one daemon at a time, and a standby daemon takes over
  by itself once the serving daemon has been silent for about 30 s (docs/config/shared-settings.md;
  docs/architecture/colony.md). On macOS and Linux the daemon can run the machine's NATS server
  itself (docs/operations.md, Managed nats-server).
- **The signer.** The signer, on the machine holding the account key, signs registrations, renewals, enrollments,
  manager requests and the admin orders that add, clone, move or retire ants; `ants channel serve` and `ants webhook
  serve` run beside it as needed (docs/operations.md, Services). Today it also serves tasks, teams, trails and
  reactions, so they share the account key's machine; a keeper serving them without the account key is planned
  (ants-qg9.9).

## Footprint

- **Small daemons.** An idle `ants daemon` serving one ant, with that ant's sense data open, stays under 10 MB of
  private memory, checked in CI on Linux and macOS (AGENTS.md; docs/operations.md, Footprint).
- **Jobs cost nothing idle.** ants keeps no runner process while no job runs; a job's processes live only while it runs
  (planned; quang, 2026-12-16, ants-fk5.2).
- **Harnesses are extra.** Harness processes run outside the daemon's budget, capped and stopped when idle (quang,
  2026-11-13, ants-bdh). When the machine runs low on memory, each ant stops its idle harnesses and runs at most one
  until memory recovers (docs/operations.md, Footprint).
- **Open files.** The daemon raises its own open-file limit and says when the machine's limit is too low; running out
  holds messages rather than losing them (docs/operations.md, Services).

## Setting up

- **Signing up.** The main path: a person signs up on the host's page and gets a colony with no setup at all, then
  pairs each machine with `ants login` ([accounts.md](accounts.md)) (quang, 2026-12-11, ants-7yv).
- **The host.** The host of the shared hub runs the accounts service, the hosted signer, the colonies' keepers and
  the service holding the operator's signing key, all of them ants, and keeps the operator's root key offline
  ([accounts.md](accounts.md#the-host-and-its-parts)) (quang, 2026-12-11, ants-7yv).
- **One machine.** Local setup brings up a local NATS server, the config file with its first ant, background services,
  shell completions and a health check, and picks the installed harness (docs/cli.md, Identity, setup, completions and
  doctor).
- **Many machines.** The operator issues a leaf node's credentials and an enrollment where the account key is,
  configures the leaf on the worker, adds the ant there and approves it (docs/transport.md, Leaf nodes; README.md, Quick
  start). Adding, moving and retiring ants afterwards is [colony.md](colony.md#the-life-of-an-ant).
- **On a shared cluster.** The owner sets up the colony with ants alone, its keys and signer included, and gives the
  host the public keys of its bus and store accounts, which ants shows; the host's operator signs the accounts, on a
  cluster running the NATS settings ants needs. ants needs nothing else of the host's, though a host may also take
  the colony's revocations ([colony.md](colony.md#a-colony-on-a-hub)) (quang, 2026-12-10, ants-y8j). ants gives the
  colony's side only: the host signs the accounts and takes revocations with NATS tools of its own, and tools in ants
  for the host of a shared hub, adding colonies, upgrading every account at once and keeping the allowed origins of
  the hosted pages, come later (quang, 2026-12-10, ants-wju).
- **Several colonies on one machine.** One install holds credentials for each colony its user belongs to, and the
  machine runs a daemon for each colony it serves ants of (quang, 2026-12-10, ants-y8j).
- **Platforms.** Release binaries cover Linux x86_64 and arm64, macOS arm64 and Windows x86_64 (README.md). Linux and
  macOS run every role, ants as user services; Windows is for the CLI and clients only (quang, 2026-12-10, ants-lxj;
  docs/operations.md, Platforms and upgrades).
- **Services restart themselves.** Every installed service starts again after any exit; only a stop through the
  service manager keeps one stopped (docs/operations.md, Services).
- **Config changes apply live.** The daemon picks up an edited config file within seconds: added ants start, removed
  ones finish what they are doing, changed ones restart, unchanged ones carry on, and an invalid file is refused while
  the previous one keeps running (docs/config.md, Precedence and reload). A changed ant drains for a bounded time
  only: past the bound, the work it still runs stops and is redelivered, never lost and never run twice at once; an ant
  that cannot take work is never reported healthy, an operator can recover it, and the other ants keep working (quang,
  2026-12-14, ants-mr9; planned, ants-mr9).
- **Container demo.** A three-node colony in containers shows a hub, two leaf machines, an admin and a personal
  assistant working together (docs/container-demo.md).

## Health and diagnosis

- **`ants doctor`** checks the client and the service it reaches. Checks of local services, storage, listeners,
  leaf nodes and harnesses run where those components are installed. All checks stay read-only and name the fix
  ([clients.md](clients.md#ants-doctor), planned, quang, 2026-12-16, ants-jbg).
- **Logs say what to do.** When a NATS server or the hub's storage has been out of reach for a minute, the daemon logs
  one error naming the command to start or restart it, and logs again when it answers (docs/operations.md, Services).
- **Metrics.** The daemon and the services serve health and Prometheus metrics on request, off by default
  (docs/operations.md, Monitoring). Reply reactions and trail ratings are exported as separate feedback signals,
  neither an automated quality score (quang, 2026-12-03, ants-tyixc).
- **Storage warnings.** Before the hub's storage fills, the default human is warned once, naming what takes the room; a
  full store holds messages without spending their attempts until room returns
  (docs/architecture/storage.md#dead-letters, docs/architecture/storage.md#jetstream-storage).
- **A host's caps.** On a shared cluster, ants works within the limits the host sets for the colony's account, and
  `ants doctor` warns as the colony nears its storage, stream and consumer caps; the cluster does not show a colony
  its connection and subscription caps (quang, 2026-12-10, ants-y8j).

## Reliability

- **Nothing is acknowledged before it is stored.** A daemon acknowledges a message only after its effects, such as the
  reply, are stored, so a crash or restart redelivers rather than loses (AGENTS.md; docs/features.md, Architecture).
- **Bounded retries, then a human.** A message gets 5 prompt attempts, then becomes a dead letter that escalates
  and can be replayed or dropped (`ants dead`). Waiting on a sign-in, a provider limit, a full store or an unreachable
  hub spends no attempt (docs/architecture/storage.md#dead-letters).
- **No lost or duplicate replies.** The soak test runs a colony on an isolated server for an hour, optionally a day,
  checking for lost or duplicate replies, memory, open files, child processes and storage growth (AGENTS.md).
- **Stress probes.** Scalable end-to-end cases push volume, churn, flapping links, malformed input, a full hub, channel
  storms and many ants (quang, 2026-11-23, ants-4n1er: "Imagine you're a user trying to break things"). They run by
  hand, not on pull requests (AGENTS.md).
- **Latency under load.** Starting 1,000 new worktree sessions across 200 ants is measured against a two-second p99
  for an ant's provider to hear of each. It is a goal, measured, not a promise or a test assertion, and is not met yet
  (quang, 2026-12-10, ants-lxj; AGENTS.md; ants-gelpo).
- **What is promised under load.** Only the idle daemon's 10 MB budget and no lost or duplicate replies; there is no
  ceiling on memory under load (quang, 2026-12-10, ants-lxj).

## Upgrades and releases

- **Before 1.0** the service accepts the current and immediately preceding API protocols across upgrades
  (planned, quang, 2026-12-20, ants-jbg.1). No other compatibility is promised, including stored state, hooks,
  NATS and MCP (quang, 2026-12-03, ants-juktx, quang, 2026-12-10, ants-lxj). Compatibility from 1.0 on is
  for 1.0 to decide (quang, 2026-11-23, ants-a7pr0).
- **Manual migration.** Installing a binary migrates nothing. Before starting an upgraded deployment the operator
  stops the services, backs up, and migrates or removes incompatible state by hand; ants refuses incompatible data and
  credentials without modifying them (quang, 2026-12-03, ants-juktx; docs/operations.md, Updating from a release).
- **Hub first.** The hub and the signer's machine upgrade first, the other machines after; automatic installs never
  take a machine past the version the signer runs (docs/operations.md, Automatic updates).
- **Updating.** Replace the installed package and any bundled NATS server with a release checked against its
  published digest, leaving the old one untouched on any failure; running services finish their work in flight and
  restart on the new binary (docs/operations.md, Platforms and upgrades). A daemon restarting for a new binary drains
  for at most a configurable time, as launchd's `ExitTimeOut` bounds a SIGTERM, then stops the prompts still running
  and exits for its restart (quang, 2026-12-12, ants-vgf; planned, ants-vgf). `auto_update` lets a daemon check for,
  or install, new stable releases: opt-in, off by default (docs/operations.md, Automatic updates).
- **Where releases come from.** ants lives on anthub; GitHub quanghle/ants is a mirror pushed from anthub that builds
  releases from tags (quang, 2026-12-10, ants-lxj); installs come from the GitHub mirror (quang, 2026-12-10,
  ants-lxj). Each release publishes archives for every supported platform with
  digests and build provenance, and release notes listing the commits landed since the
  previous release, those that changed this spec under a heading of their own, as requirements live only in
  `docs/spec` (quang, 2026-12-10, ants-lxj; ants-cfn). The previous release is the latest one published: the commits
  of a tag whose release was never published are listed once, in the notes of the next release published (planned;
  quang, 2026-12-14, ants-u0i.2, ants-1h1). Release binaries carry no page of the web client: ants-web releases and
  hosts it on its own (quang, 2026-12-10, web-c8k; quang, 2026-12-10, ants-vxe).

## Webhooks and notifications

- **Ingress.** `ants webhook serve` turns HTTP posts from outside systems, verified by signature, into new threads for
  an ant or a channel, trail runs, or tasks on a board (docs/webhooks.md, Webhook ingress).
- **Untrusted by default.** Threads a webhook or schedule starts get read-only tools unless the webhook allows more,
  until a human messages the ant there, and mentions come only from the webhook's config, never from the payload
  (docs/webhooks.md, Webhook ingress).
- **Notifications.** The same server pushes what a human must act on to ntfy, Slack, Telegram, a program or an HTTP
  endpoint, with approve and reject links, respecting quiet hours, snoozes and muted threads (docs/webhooks.md,
  Notifications).
- **Stand-ins.** While a human is away, tool requests and escalations meant for that human go to the human's stand-in
  (docs/webhooks.md, Stand-in).
- **anthub's events.** In a colony running anthub, notifications to ants about pull requests come from anthub's events
  submitted over HTTP (planned, quang, 2026-12-20, ants-jbg.1). Webhook notifications stay for outside services
  only (planned, quang, 2026-12-09, hub-p95.4).

## Schedules

A schedule sends a message to an ant or a channel, or starts a saved trail, on a cron or interval timetable in a chosen
time zone. A firing goes out once even with several daemons or restarts. A missed firing, including one for a paused
ant, is skipped unless the schedule catches up, which sends only the latest missed firing, marked late. Schedules post
as webhooks do, so their threads are untrusted (docs/config/schedules.md).

## Hooks

- **Observers.** External programs act on bus events as read-only observers with credentials of their own: tool
  requests and decisions, dead letters, escalations, questions, trail run ends, settled admin orders, team, status and
  colony changes. `ants hook run` runs a command per event (docs/hooks.md).
- **The contract.** The hooks contract records the subjects, consumers and documents hooks rely on in the installed
  release, with no compatibility promised: hooks must ignore additive changes; removing, renaming or changing the
  meaning of what hooks read is a breaking change announced in the release notes, and incompatible hooks are migrated
  by hand on a breaking upgrade (quang, 2026-12-10, ants-lxj; ants-dnd.207; docs/hooks.md, Versioning).

## Out of scope, and why

- **Migration tooling and compatibility shims.** Upgrades migrate nothing; operators migrate or reset by hand until
  1.0 (quang, 2026-12-03, ants-juktx).
- **GitHub as the home of ants.** ants lives on anthub; GitHub only mirrors it and builds releases from its tags
  (quang, 2026-12-10, ants-lxj).
- **Any dependency of ants on anthub.** A colony installs, runs and upgrades fully without anthub (quang, 2026-12-10,
  ants-lxj).
- **Stress runs on every pull request.** They take minutes, so they run by hand (AGENTS.md).
- **Daemons and services on Windows.** Windows is for the CLI and clients; service installation and automatic reloads
  cover launchd and systemd only (quang, 2026-12-10, ants-lxj; docs/operations.md, Platforms and upgrades).
