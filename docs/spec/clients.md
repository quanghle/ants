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

## The `ants` command line

One binary, `ants`, is every role: the CLI, `ants chat`, the daemon and the services (README.md). As a client it gives
humans and scripts every action one command at a time, grouped by area: setup and identity (colony.md), conversation and
delivery (messaging.md), ants and teams (ants.md, colony.md), tasks and boards (tasks.md), trails (trails.md), schedules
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

- **The browser is a device of its human.** It reaches the bus itself with web credentials of its own, signed when
  the person signs in on the host or registers with a self-hosted colony's signer, or granted by an admin; no server
  holds a human's credentials for it (quang, 2026-11-23, ants-e6n5e, C1 a, C4 b; quang, 2026-11-23, ants-9tty7.22;
  quang, 2026-12-11, ants-7yv). The browser talks to the hub's WebSocket, to anthub's API and, on the host, to the
  accounts service directly, with nothing between them, and the CDN that serves the page is one more server that holds
  no credentials and keeps no session (quang, 2026-12-10, web-c8k; ants-9tty7.1, .22; ants-7yv).
- **Signing up.** The hosted page offers Google, Apple, GitHub and passkeys, lists colonies, devices and linked
  providers, and creates team colonies and invitation links ([accounts.md](accounts.md)) (quang, 2026-12-11,
  ants-7yv) (quang, 2026-12-16, ants-f5w). A hosted team colony can also offer sign-in through the enterprise
  issuer configured by its owner. A web device never has admin rights and may approve only non-admin devices
  (quang, 2026-12-20, ants-f5w) (planned, web-idv.14).
- **Its key stays in the browser.** The browser's key cannot be copied out of it, and a browser that cannot keep one so
  is refused (quang, 2026-11-23, ants-e6n5e, C5 b).
- **Same logic.** The page runs the client logic the CLI and `ants chat` share (quang, 2026-11-23, ants-e6n5e, C2 b).
- **Released and hosted apart from ants.** ants-web releases on its own and its page is hosted on its own, as a
  Cloudflare Worker, scaling apart from ants (quang, 2026-12-10, web-c8k; quang, 2026-12-10, ants-vxe). Every colony
  signed up on the host shares one origin, the colony named in the path, and a self-hosted colony has an origin of its
  own (quang, 2026-12-11, ants-7yv). A self-hosted colony's page learns its hub, its anthub when the colony runs one,
  and the bootstrap credentials it registers its device with from its host's entry in the deployment's directory, not
  from anything ants generates (quang, 2026-12-10, web-c8k; ants-9tty7.12); its content security policy allows its own
  origin, its colony's hub and, when configured, its anthub only, set per host from that directory (ants-9tty7.38;
  web-c8k). On the host the page needs no bootstrap credentials, as its device's credentials come from signing in, and
  its content security policy allows its own origin, the shared hub, the shared anthub and the accounts service only
  (ants-7yv).
- **ants serves no page.** ants never fetches, pins, embeds or serves the web client's page, on a hub or on a single
  machine: ants has no `ants web` or `ants web export`, no build feature for the page and no pinned digest of it
  (quang, 2026-12-10, ants-vxe; ants-9tty7.21, .29) ([operations.md](operations.md#upgrades-and-releases)).
- **The latest page, versions informational.** Before 1.0 the hubs and the latest page are upgraded together, and an
  older hub is told to run `ants update` (quang, 2026-12-10, web-c8k, settled question 3; ants-9tty7.28). The page
  shows the ants release it is built against and the hub's ants version where the hub states one, refuses nothing on
  them, and offers a reload when a newer page is deployed (quang, 2026-12-10, web-c8k; ants-9tty7.25; planned,
  ants-vb5).
- **Rights from its credentials.** Web credentials carry a device id, and the page's views follow the rights their
  allow lists grant; neither web nor bootstrap credentials are refused for another permissions version (ants-9tty7.34;
  web-c8k; planned, ants-bwb). A view its credentials lack a right for is hidden, with an offer to renew them. Besides
  messages, a web device reads tasks, trail runs and anthub's events on the bus, read-only: boards, tasks, the task
  queue and trail runs by direct gets, their changes from the republish of their streams on `ants.kv.<bucket>.>`,
  creating no consumer, from permissions version 5 (web-c8k; quang, 2026-12-15, ants-iun). It also reads its own human's thread states, read-only, so that it counts what waits on the human as home
  does: the human's reminders, snoozes, pinned and archived threads, the snoozes, pins and archives its assistant keeps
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
  into another repo"), against ants-client at an ants release tag, never a checkout of ants beside it; its checks run
  the page against the downloaded, verified ants release of that tag (ants-9tty7.27, .29; web-c8k). ants-web is the web
  client of the colony and of anthub, and its repo lives on anthub (ants-web.git) (quang, 2026-12-10, web-cc9), with
  no GitHub mirror (quang, 2026-12-10, ants-vxe).
- **Messages first, then parity.** The first version reads and sends messages on threads, light and dark, phone first;
  then the page grows to the rest of `ants chat` (quang, 2026-11-23, ants-e6n5e, C3 c). The first version is messages
  only, Home left out; after it come tool requests and questions first, then the rest of parity (quang, 2026-12-10,
  ants-lxj). Threads and sending are planned (planned, ants-8u0.1), the rest after them (planned, ants-rix).
- **Links, then push.** Notifications reach a human as links to the page first, Web Push later (quang, 2026-11-23,
  ants-e6n5e, C8 a; planned, ants-rix.4).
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
not ok. It covers config and credentials, the bus and the colony, ants and sense, trails, schedules, teams, channels,
tasks, the services and the WebSocket listeners, each of which must set a non-empty `allowed_origins`, as the hosted
page reaches the hub's WebSocket; it checks no page (docs/cli.md#identity-setup-completions-and-doctor; quang,
2026-11-23, ants-9tty7.21; quang, 2026-12-10, ants-vxe).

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
- **Compatibility between the page, ants and anthub before 1.0.** No backward compatibility (quang, 2026-12-10,
  ants-lxj): any change may break between them and none bumps a version; the hubs and the latest page are upgraded
  together, and the versions the page shows are informational (quang, 2026-12-10, web-c8k; ants-9tty7.28).
- **`ants dash`.** It is to be removed; the terminal's client is `ants chat` (quang, 2026-11-18, ants-yyiru; quang,
  2026-12-10, ants-lxj).
- **Home order steering ants.** Marking a thread done, snoozing it or reordering home changes what the human sees, never
  an ant's work (quang, 2026-11-15, ants-ved.164).
- **Assistants impersonating humans.** An assistant acts for a human as itself, and its risky acts need the human's
  confirmation (quang, 2026-11-15, ants-9ejt9.9).
- **Dependence on anthub.** ants never depends on anthub and works fully without it; anthub depends on ants one way
  (quang, 2026-12-10, ants-lxj).
