# Clients

Clients are the surfaces through which humans, ants and operators use ants: the `ants` command line, the terminal UI
`ants chat`, the web client, the MCP tools an ant gets in its session, `ants doctor`, admin orders and the skills in
`contrib/skills/`. Humans use the CLI, `ants chat` and the web page to start work, answer questions and tool requests
and follow what ants do; ants use their MCP tools and skills; operators use the CLI, `ants doctor` and admin orders to
run machines they may not sit at. The clients exist so that every feature reaches each user where that user works,
and so that what one surface shows, the others agree with (docs/cli.md; AGENTS.md).

This area owns which surfaces exist, what each offers and the rule that features land on all of them. What a message,
channel, question or escalation does is [messaging](messaging.md); tasks are [tasks](tasks.md); trails are
[trails](trails.md); memory and the brief are [sense](sense.md); an ant and how it runs is [ants](ants.md); teams, the
life of an ant, credentials and devices are [colony](colony.md); installs and listeners are
[operations](operations.md).

## A feature lands with its surfaces

- **Every surface, or a reason.** A new feature says, for each surface (the CLI, `ants chat`, the web client,
  MCP tools, admin orders, `ants doctor`, the docs, `contrib/skills/`), what the feature offers there or why nothing; a
  feature lands with its surfaces, or with tasks for the ones still missing (AGENTS.md).
- **Chat parity.** Every CLI command and every MCP tool of ants maps to a slash command, key or view of `ants chat`, or
  to an exemption saying why it has none, and a test fails while one maps to none (quang, 2026-11-18, ants-ved.324).
- **Docs.** `README.md` and `docs/` describe what exists on main; a test fails while a long flag of a command is named
  in neither (AGENTS.md).
- **One logic.** What a human's client derives from what it reads (home, unread, waiting on me, thread states, where a
  message goes) is computed once and shared by the CLI, `ants chat` and the web client, so the three agree (quang,
  2026-11-23, ants-e6n5e, C2 b; docs/architecture/clients.md).
- **Text of others.** Text written by ants or other humans is shown with terminal control characters removed, so a
  message cannot drive the terminal showing it (docs/cli.md#text-written-by-others).

## Several colonies

A person may belong to several colonies, on hubs of their own or as accounts of one shared cluster
([colony.md](colony.md#a-colony-on-a-hub)). One install holds credentials for each colony, and the CLI and `ants chat`
switch between them (quang, 2026-12-10, ants-y8j). Since nothing crosses colonies, each surface acts in one colony at
a time:

- **The CLI and `ants chat`** act in one colony and switch to another (quang, 2026-12-10, ants-y8j).
- **The web client** is a device of its human in one colony; how a page reaches the colonies of its human is ants-web's
  (web-c8k).
- **MCP tools** need nothing: an ant belongs to one colony, and its tools reach only that colony.
- **Admin orders** reach only the machines and ants of the colony whose admin sends them.
- **`ants doctor`** warns as a colony nears the storage, stream and consumer caps of a shared host (quang,
  2026-12-10, ants-y8j).
- **The docs** say how to set up a colony on a shared cluster and how to switch colonies; **`contrib/skills/`** need
  nothing, as an ant works in one colony.

## Remote clients

Planned after 0.17 (quang, 2026-12-16, ants-jbg, web-2x5). A CLI-only install, including `ants chat`, and
ants-web use the same authenticated HTTP operations and resumable server-sent events (SSE). A human can send
and read messages, follow tasks and live progress, and see the same [milestone status](tasks.md#milestones)
from either. A read-only view stays read-only. The clients share a machine-readable contract for operations,
errors and events. The page uses native TypeScript for this contract (quang, 2026-12-16, web-2x5).

- **One contract.** The API schema is generated from ants-proto and checked for drift. The service computes
  shared views such as home for the page. Results are checked against the CLI so both show the same work
  (quang, 2026-12-20, ants-jbg.1).
- **One device, one colony at a time.** Keys stay on the device. The device signs each ants request.
  No ants session is issued (quang, 2026-12-20, ants-jbg.1). Registration and renewal reach the signer
  through the service. An administrator can approve a new device over HTTP from any authenticated
  device of that administrator. Only the signer holds the account key and signs credentials
  (quang, 2026-12-16, ants-jbg). Granting admin rights requires an explicit grant
  for that device and fresh authentication by the approver for that grant. A web device can approve only
  non-admin devices ([colony.md](colony.md#admins-and-admin-orders), quang, 2026-12-20, ants-f5w).
- **Access follows the device.** Each operation preserves the rights and limits of permissions version 5.
  No request, event or cursor gives access across accounts or colonies. The service checks current rights on
  request, replay and live delivery. Revocation ends the affected streams at once and late answers can no longer
  update the view (quang, 2026-12-16, ants-jbg, ants-vct).
- **Sealed messages** and attachments stay sealed through storage, delivery and replay. Only a device with a
  recipient key can open them. The page shows a sealed message as sealed until opening it is supported
  ([messaging.md](messaging.md#sealed-messages-between-humans), quang, 2026-12-16, ants-jbg).
- **While disconnected** a client fails writes immediately and marks cached reads stale, even on a machine
  where [workers keep running](operations.md#what-runs-where) (quang, 2026-12-20, ants-jbg.1).
- **On reconnect** the client resumes from the last event with an opaque cursor valid only for that service,
  colony, scope, source generation and restore epoch. Repeated events for the same item and revision count
  once. A gap or stale cursor calls for a fresh snapshot of the affected scope. Stored messages, deadlines
  and wakes survive a longer absence (quang, 2026-12-16, ants-vct, ants-l1m). The initial replay window is
  24 hours. Confirm the final window after measurements in ants-zf9 and hub-g6t (quang, 2026-12-20, ants-jbg.1).
- **Versions.** The service supports the current and immediately preceding API protocols so the CLI and open
  pages can keep working through a service upgrade. This window follows protocol versions, independent of
  release numbers (quang, 2026-12-20, ants-jbg.1).
- **Other surfaces** (quang, 2026-12-16, ants-jbg). Admin orders travel over HTTP with the administrator's
  proof for the target machine to check. Session MCP tools stay local to the daemon, so the board and trail
  skills need no changes. The messaging skill in `contrib/skills/` covers selecting a service and signing in.
  The docs cover the API, device access, installing each role, restarting the service, upgrading and recovering
  from an interrupted upgrade.

## The `ants` command line

The CLI gives humans and scripts remote commands grouped by area (planned, quang, 2026-12-16, ants-jbg).
These cover identity (colony.md), conversation and delivery (messaging.md),
ants and teams (ants.md, colony.md), tasks and boards (tasks.md), trails (trails.md), schedules
and reminders, and operations (operations.md). The commands are listed in docs/cli.md#commands. Bare `ants` on a
terminal opens `ants chat` (docs/cli.md).

## `ants chat`

`ants chat` is the human's main client: a work-first terminal UI where a human starts work, answers what waits on the
human and reads what ants did, without leaving the keyboard (quang, 2026-11-15, ants-ofmi). Its plan is the one of
2026-11-18: reading in full, a bar that sends what is typed and says where, answering in place, keys and places, and the
terminal's mouse, notifications and clipboard (quang, 2026-11-18, ants-yyiru).

- **Home.** A queue of one row per thread under its most pressing reason: first what waits on the human (tool requests,
  questions, stuck threads, task notices), then unread direct messages and mentions, due reminders, and finished threads
  with unread answers (quang, 2026-11-16, ants-uj3v1.4; quang, 2026-11-16, ants-uj3v1.5; quang, 2026-12-06,
  ants-uj3v1.12; docs/cli.md#ants-chat).
- **Threads.** A thread shows its messages in full with reactions, attachments, quoted replies, the ants' tool calls and
  a summary on request; images render inline where the human turns it on (docs/cli.md#ants-chat). Question and tool
  request cards are answered in place with one key, a rejection optionally carrying a note (quang, 2026-11-17,
  ants-eszte).
- **The bar.** The command bar sends what is typed where its title says: the open thread, an ant or a human, a channel,
  or a slash command, with a palette of every place and command. A message to a busy thread steers it unless marked to
  wait (quang, 2026-11-18, ants-yyiru; docs/cli.md#ants-chat-command-bar).
- **Work and channels.** Work shows what each ant is doing, its delegations and its tasks, with task boards beneath
  (tasks.md), and each board's milestones with their progress, blockers and readiness by board and overall, and what a
  removal leaves to do or watch on a forge (planned; quang, 2026-12-14, ants-nu3, ants-nu3.3.2;
  [tasks.md](tasks.md#milestones)). A channel's view shows its description, members and threads by state, and lets those
  allowed edit its members (quang, 2026-11-17, ants-h06gr).
- **Trails.** A side panel lists the trail runs reporting on a thread, and a step's thread names its run (quang,
  2026-12-05, ants-1e69f).
- **Ants across machines.** An ant's view shows its settings, memories and schedules and sends admin orders to the
  machine running it, wherever that is (quang, 2026-11-15, ants-5ggma). On the account-key machine, `ants chat` also
  approves the enrollment and renewal requests of devices (docs/cli.md#ants-chat; colony.md).
- **Terminal.** While unfocused, a new home item rings the bell once and raises a terminal notification, and the tab
  title counts home items; links are clickable and copying reaches the system clipboard
  (docs/cli.md#terminal-interaction).
- **Sent means stored.** A message shows as sent once the hub stored it (messaging.md).

`ants dash`, an earlier terminal dashboard, is to be removed: the terminal's client is `ants chat` alone (quang,
2026-11-18, ants-yyiru: "ignore ant dash"; quang, 2026-12-10, ants-lxj; planned, ants-oki).

## The web client

The web client lets a human use ants from a browser, phone first, without installing ants (quang, 2026-11-23,
ants-e6n5e).

- **The browser is a device of its human.** Its own credentials come from signing in on the host, registering
  with a self-hosted colony's signer or an admin grant. No server holds the human's private key (quang, 2026-11-23,
  ants-e6n5e, C1 a, C4 b). The page reaches the [ants service](#remote-clients), anthub when configured and,
  on the host, the accounts service (planned, quang, 2026-12-16, ants-jbg, web-2x5).
- **Signing up.** The hosted page offers Google, Apple, GitHub and passkeys, lists colonies, devices and linked
  providers, and creates team colonies and invitation links ([accounts.md](accounts.md)) (quang, 2026-12-11,
  ants-7yv) (quang, 2026-12-16, ants-f5w). A hosted team colony can also offer sign-in through the enterprise
  issuer configured by its owner. A web device never has admin rights and may approve only non-admin devices
  (quang, 2026-12-20, ants-f5w) (planned, web-idv.14).
- **Its key stays in the browser.** The browser's key cannot be copied out of it, and a browser that cannot keep one so
  is refused (quang, 2026-11-23, ants-e6n5e, C5 b).
- **Shared views.** The page displays the [service's results](#remote-clients) for views shared with the CLI
  and `ants chat` (planned, quang, 2026-12-20, ants-jbg.1).
- **Released and hosted apart from ants.** ants-web releases on its own and its page is hosted on its own, as a
  Cloudflare Worker, scaling apart from ants (quang, 2026-12-10, web-c8k; quang, 2026-12-10, ants-vxe). Every colony
  signed up on the host shares one origin, the colony named in the path, and a self-hosted colony has an origin of its
  own (quang, 2026-12-11, ants-7yv). The deployment directory names the self-hosted
  colony's service and optional anthub. The page's content security policy allows its own origin and the configured
  services only, including the accounts service on the host. The page needs no bus credentials to register
  (quang, 2026-12-10, web-c8k, planned, quang, 2026-12-16, ants-jbg).
- **ants serves no page.** ants never fetches, pins, embeds or serves the web client's page, on a hub or on a single
  machine: ants has no `ants web` or `ants web export`, no build feature for the page and no pinned digest of it
  (quang, 2026-12-10, ants-vxe; ants-9tty7.21, .29) ([operations.md](operations.md#upgrades-and-releases)).
- **Versions.** The page shows the release used to build it and the service release when available, and
  offers a reload when a new page is deployed (quang, 2026-12-10, web-c8k, planned, ants-vb5). The
  [API protocol](#remote-clients) determines support (planned, quang, 2026-12-20, ants-jbg.1).
- **Rights from its credentials.** Web credentials identify the device. A different permissions version alone
  never disqualifies web or bootstrap credentials. A view without the required rights is hidden with an offer
  to renew (quang, 2026-12-10, web-c8k, ants-9tty7.34, planned, ants-bwb). Besides messaging, the page has
  read-only access to boards, tasks, the queue, milestones, trail runs and forge events (quang, 2026-12-15,
  ants-iun, planned, quang, 2026-12-16, ants-jbg). It also reads its own human's thread states, read-only,
  so that it counts what waits on the human as home does: the human's reminders, snoozes,
  pinned and archived threads, the snoozes, pins and archives its assistant keeps
  for it included, and which threads are done; never another human's, and never a write (quang, 2026-12-09,
  hub-p95.7, ants-vlz). It takes the assistant's only from an ant both the human's standing grant designates
  and a current record verifies, issued as that human's assistant with a key not revoked; neither alone is enough
  ([colony.md](colony.md#personal-assistants); quang, 2026-11-15, ants-y6zhm). It makes that check itself, as every
  reader of signed claims does ([colony.md](colony.md#revocation)), from the two reads every ant already has: an ant's
  record as an assistant and whether a key is revoked, each read by name; never a listing of them, a human device's
  keys, or a write. With no verified assistant it leaves the assistant's marks out and its count stands; while it cannot
  verify, it shows the count as unavailable, never one that may differ from home's (ants-vlz). A milestone's
  status view, read-only, agrees with `ants chat`'s (planned; quang, 2026-12-14, ants-nu3;
  [tasks.md](tasks.md#milestones)).
- **Its own repo.** The page is built in the repo ants-web (quang, 2026-11-23, ants-a7pr0: "we should separate web app
  into another repo"), against the contract at an ants release tag, never a checkout of ants beside it; its checks run
  the page against the downloaded, verified ants release of that tag (ants-9tty7.27, .29; web-c8k). ants-web is the web
  client of the colony and of anthub, and its repo lives on anthub (ants-web.git) (quang, 2026-12-10, web-cc9), with
  no GitHub mirror (quang, 2026-12-10, ants-vxe).
- **Messages first, then parity.** The first version reads and sends messages on threads, light and dark, phone first;
  then the page grows to the rest of `ants chat` (quang, 2026-11-23, ants-e6n5e, C3 c). The first version is messages
  only, Home left out; after it come tool requests and questions first, then the rest of parity (quang, 2026-12-10,
  ants-lxj). Threads and sending are planned (planned, ants-8u0.1), the rest after them (planned, ants-rix).
- **Links, then push.** Notifications reach a human as links to the page first, Web Push later (quang, 2026-11-23,
  ants-e6n5e, C8 a; planned, ants-rix.4).
- **Hidden tabs.** A hidden tab pauses its detailed views and keeps its lightweight notifications; visible again, it
  checks its rights afresh and catches up before showing them (quang, 2026-12-16, ants-l1m, decision 5; planned,
  web-os8).
- **Code views where anthub runs.** In a colony running anthub, the page shows anthub's pull requests, checks, merge
  queue and sources beside the boards, threads and ants, read from anthub directly, and says so when anthub is out of
  reach (planned; quang, 2026-12-09, hub-p95.7). Its progress view puts on one page what waits on the human, the merge
  queue, the runners, main's red checks and spend by task (quang, 2026-12-09, hub-p95.7; what waits on the human
  planned, web-c2n).

## MCP tools of an ant

An ant reaches ants through MCP tools served in its harness session and described by the server's instructions. Which
tools it gets depends on its role; the full list is docs/architecture/mcp-tools.md:

- every ant: messaging, notes, reactions, attachments, questions, escalation and channels (messaging.md), teams
  (colony.md), tasks (tasks.md), trail runs, tips and saved trails (trails.md), and the `sense_*` tools of its provider
  (sense.md);
- members of an escalation chain decide tool requests; a channel's owner ant manages that channel; a lead manages its
  team; a manager ant adds and retires ants (colony.md);
- an ant navigating a trail run answers the run waiting on it, and a step's ant can ask its run to change route
  (trails.md);
- a human's assistant reads the human's queue and acts for the human, each risky act confirmed on the human's device
  (quang, 2026-11-15, ants-y6zhm; docs/auth.md#tools-acting-for-its-human).

What another ant wrote of itself, its whoami and profile, is marked as that ant's own words, a role and not an
instruction (docs/architecture/mcp-tools.md).

## `ants doctor`

`ants doctor` audits a machine without changing it: each check reports ok, warn, fail or skip, with the fix for anything
not ok. On a CLI-only install it checks configuration, device credentials, service reachability, versions and
colony health. Local service and worker checks cover the bus, listeners, storage, ants and sense, harnesses,
trails, schedules, teams, channels and tasks. There is no page to check locally (docs/cli.md, quang, 2026-12-10,
ants-vxe, planned, quang, 2026-12-16, ants-jbg).

## Admin orders

An admin, a human whose credentials carry the admin tag, runs ants on another machine with orders: change an ant's
settings, pause, resume or restart it, read its settings and all its memories, the memory files of its harness and its
repository's bd memories included (any human reads its core and sense memories without an order,
[colony.md](colony.md)), stop or resume a trail, and the changes of an ant's life that colony.md describes. A human's
assistant sends an order only with the human's confirmation (docs/auth.md#admin-orders; quang, 2026-11-15, ants-5ggma).

- An order reaches a machine that is offline once it returns, is applied once, and reports its outcome to its sender
  (docs/auth.md#admin-orders).
- The machine's config stays the source of truth: an order edits it as a human at the machine would (quang, 2026-11-15,
  ants-5ggma).
- A machine can refuse every order (docs/auth.md#admin-orders).

## Skills in `contrib/skills/`

Skills teach an ant in a harness how to use ants beyond its tools' own descriptions: messaging with the CLI, writing and
running trails, working the task board, and watching a pull request with a trail (contrib/skills).

## Out of scope, and why

- **A hosted service holding humans' credentials.** The web page is a device of its human, and no server, the CDN
  serving the page included, signs in for anyone or holds a human's credentials; the host's accounts service checks
  who a person is when the person signs in, and keeps no session or token of it (quang, 2026-11-23, ants-9tty7.22;
  quang, 2026-12-10, web-c8k; ants-7yv). Access one service grants a device is that service's alone and authorizes
  nothing at another; a device's credentials reach another colony's resources only through a service's own grants
  ([accounts.md](accounts.md#identity)) (quang, 2026-12-16, ants-f5w).
- **A page served by ants.** ants serves no page of the web client, not even on a single machine; ants-web's own
  hosting serves it (quang, 2026-12-10, ants-vxe).
- **Everything in the web client's first version.** It leaves out tool requests, questions, home, channels, reactions,
  attachments and human direct messages, which come with parity later (quang, 2026-11-23, ants-9tty7.23; quang,
  2026-12-10, ants-lxj).
- **General backward compatibility before 1.0.** Releases may break compatibility (quang, 2026-12-10,
  ants-lxj). The only exception is the [ants API window](#remote-clients) (planned, quang, 2026-12-20, ants-jbg.1).
- **`ants dash`.** It is to be removed; the terminal's client is `ants chat` (quang, 2026-11-18, ants-yyiru; quang,
  2026-12-10, ants-lxj).
- **Home order steering ants.** Marking a thread done, snoozing it or reordering home changes what the human sees, never
  an ant's work (quang, 2026-11-15, ants-ved.164).
- **Assistants impersonating humans.** An assistant acts for a human as itself, and its risky acts need the human's
  confirmation (quang, 2026-11-15, ants-9ejt9.9).
- **Dependence on anthub.** ants never depends on anthub and works fully without it; anthub depends on ants one way
  (quang, 2026-12-10, ants-lxj).
