# ants product spec

ants runs teams of coding agents, called ants, on several machines at once, and lets them work with each other and with
the humans who own the work: they talk on threads and channels, take tasks from a board, orchestrate each other with
trails, and remember what they learned, without SSH, inbound public ports or a terminal left open for each of them
(quang, 2026-11-13, ants-bdh). This spec says what ants does and why, as its users see it. How it is built (the wire,
the bus's subjects and streams, crates and file formats) is rauru's, in `docs/design` once it is written, and until then
in `docs/architecture.md` and `docs/transport.md`; how to use it is the manual's, in `README.md` and `docs/`. Where the
spec and either of them disagree, the spec is what was decided, and the other is changed or the disagreement goes to
quang.

quang decides what becomes spec, and requirements live here: neither bd nor the board keeps them (quang, 2026-12-10,
ants-lxj). Every rule here cites its source where it is stated, as (quang, YYYY-MM-DD, task id):
the date quang gave in the issue when it gives one, else the date the decision closed, and the bd issue or task that
records it, sometimes with quang's words. A rule citing only an issue or a doc (`docs/tasks.md`) records behavior that
is built or filed as a requirement but that quang has not ruled on in so many words; approving this spec makes it
spec. A rule nobody decided is not spec: it is an open question for quang (see
[Open questions](#open-questions-for-quang)). Where two decisions disagree, the later one is cited and the earlier one
is not mentioned. A change to the spec replaces what it changes outright, with no record of what came before: the
history is git's and the issues'.

## Who uses ants

- **Humans** own the work. A human starts threads with ants, answers their questions, approves or rejects what they
  ask to do, owns boards and teams, and is the last stop of every escalation. Several people share a colony, each
  with an identity, an inbox and credentials of their own (quang, 2026-11-13, ants-548b). See [colony](colony.md),
  [messaging](messaging.md) and [clients](clients.md).
- **Ants** are AI agents, each run by a harness (Claude Code, Codex, Copilot, Antigravity, or another) under a name,
  a role and an identity that grows from its work. Ants message and ask each other, lead and join teams, work tasks,
  conduct trails and add worker ants from templates. See [ants](ants.md), [sense](sense.md), [tasks](tasks.md) and
  [trails](trails.md).
- **Operators** install ants, run the bus and a daemon per colony on each machine, keep the keys, and upgrade. In a
  small colony the operator and the owner are the same person. A colony runs on a NATS server of its own or as one
  account on a cluster someone else hosts for many colonies (quang, 2026-12-10, ants-y8j). See
  [operations](operations.md).
- **Services** such as anthub, the colony's git forge, build on ants: they take ants' identity and revocations from
  the bus and publish their events on it. ants serves them and never needs them (quang, 2026-12-10, ants-lxj; see
  [ants and anthub](#ants-and-anthub)).

## Principles

1. **Headless, across machines, over one bus.** An ant runs on any machine of the colony with no terminal attached,
   and reaches every other ant and human through the bus, behind NAT and firewalls, with no inbound port and no SSH
   (quang, 2026-11-13, ants-bdh).
2. **Ants settle what they can before a human is interrupted.** A question goes up a chain of ants first, and
   reaches a human only when the ants cannot settle it; conversations between ants spend bounded turn budgets so
   they cannot run on unwatched (quang, 2026-11-13, ants-lywt).
3. **Humans stay in charge.** A thread a human starts belongs to that human, who gets its answers, questions and
   escalations; what an ant's rules do not allow goes to a human, or up the ant's chain, before it runs (quang,
   2026-11-13, ants-548b; quang, 2026-11-17, ants-eszte).
4. **Nothing said is lost.** A message, a reply, a task change or a trail step survives restarts, disconnections and
   crashes, and is retried until it is answered, and answered once (quang, 2026-11-13, ants-bdh). What an ant did
   before a crash, such as a command it ran, may run again when its turn is retried.
5. **Work starts without a model.** The board assigns work and starts it; no ant has to be prompted to look for it
   (quang, 2026-12-01, ants-h38qy).
6. **Small.** One `ants` binary is the CLI, the terminal client, the daemon and the services; an idle daemon serving
   one ant, with that ant's memory open, keeps under 10 MB of private memory, and no helper process runs per session
   (quang, 2026-11-13, ants-bdh; quang, 2026-11-16, ants-e1b.9).
7. **ants stands alone.** ants works fully without anthub or any other service built on it, and never depends on one;
   such a service depends on ants one way, on a released version of its wire contract and on the bus for identity,
   revocation and events (quang, 2026-12-10, ants-lxj; quang, 2026-12-09, hub-p95).
8. **No backward compatibility.** A release may change any behavior, the wire, stored state and the hooks contract
   included; an upgrade migrates or resets incompatible state by hand, with no compatibility layer (quang, 2026-12-03,
   ants-juktx; quang, 2026-12-10, ants-lxj). A breaking change to what hooks read is announced in the release notes
   (quang, 2026-12-10, ants-lxj). Compatibility from 1.0 on is for 1.0 to decide (quang, 2026-11-23, ants-a7pr0).
9. **A feature lands with its surfaces.** A feature says what it offers on each surface (the CLI, `ants chat`, the web
   client, the MCP tools of ants, admin orders, `ants doctor`, the docs and `contrib/skills/`) or why it offers nothing
   there, and lands with them or with tasks for the ones still missing (quang, 2026-11-18, ants-rjatj.12).

## The areas

| Spec                         | What it settles                                                                          |
| ---------------------------- | ---------------------------------------------------------------------------------------- |
| [colony](colony.md)          | who is in a colony and how each is known and trusted: humans, ants, teams, keys, services |
| [ants](ants.md)              | an ant and how it runs: its harness, model, workdir, tools, budgets, steering             |
| [messaging](messaging.md)    | threads, messages, questions, channels, attachments, reactions, escalations               |
| [clients](clients.md)        | the surfaces: the CLI, `ants chat`, the web client, the MCP tools, `ants doctor`          |
| [tasks](tasks.md)            | the board: tasks, assignment, attempts, waits, reviews                                    |
| [trails](trails.md)          | scripts that orchestrate ants, saved, rated and found by the colony                       |
| [sense](sense.md)            | an ant's identity, memory and private work, and the dreams that grow them                 |
| [operations](operations.md)  | installing, running and upgrading a colony, webhooks and hooks                            |

## ants and anthub

anthub, the colony's git forge, is the first service built on ants, and quang's design of 2026-12-09 settles how the
two meet (quang, 2026-12-09, hub-p95; anthub's `docs/design/ants.md`):

- **Apart.** anthub stays its own repository, release and server on its own machine. It takes ants-proto at a released
  version; ants installs, updates and bundles nothing of anthub.
- **On the bus.** anthub connects with credentials of a `forge` role, allowed only to publish its events, read
  revocations, and read the boards' tasks and the colony's identities. It refuses a revoked key as soon as it reads the
  revocation; while the hub is out of reach it goes on with the last list it read, and catches up once the hub is back.
- **Events.** anthub publishes what happens to pull requests, checks and its merge queue as events on the bus, apart
  from the colony's messages. Events are facts, not commands, and anthub's API stays the truth. An ant's daemon wakes
  the ant on the thread linked to a pull request when the pull request changes.
- **Waits.** A task waits on an anthub pull request, check run or review natively, fired by events with no polling. A
  review recorded on anthub closes the reviewer's review task with its verdict, and a pull request linked as a task's
  result closes the task when it lands.
- **Views.** The web client gains anthub's code views (pull requests, checks, the queue, sources) beside the boards,
  threads and ants.
- **One tracker.** ants keeps the issue tracker, the boards; anthub keeps no issues.
- **Each side survives the other.** Without anthub, ants works as with no forge at all. Without the hub, anthub serves
  git, checks and its queue, holds its events and catches up once the hub is back.
- **Many colonies, one anthub.** An anthub may serve many colonies. A colony is known to it by its bus account's
  public key, which the colony's owner gives to anthub's operator; anthub verifies a credential against the account
  that signed it, keeps its own record of that key and the colony's readable name, and publishes each colony's events
  into that colony only (quang, 2026-12-10, hub-wqk; [colony.md](colony.md#a-colony-on-a-hub)).
- **Where ants lives.** The ants repository is on anthub; GitHub keeps a mirror of its default branch and tags and
  builds releases from those tags (quang, 2026-12-09, anthub's `docs/design/ants.md`, settled question 1). Installs come
  from the GitHub mirror. ants-web's repository is on anthub too (quang, 2026-12-10, web-cc9), with no GitHub mirror:
  ants-web is released and hosted on its own (quang, 2026-12-10, ants-vxe).

The `forge` role is built (hub-p95.3); what else ants gains for these, the events' stream, the native waits and the
code views, is planned in anthub's tasks hub-p95.4 to hub-p95.7.

## What is planned

Work quang has decided and the team has not finished, each area marking its part as planned with the task that carries
it: the web client's first version and its way to parity with `ants chat` (ants-8u0, ants-rix); the web client released
and hosted by ants-web on its own (web-c8k's follow-ups); the board's pilot and the questions asked again after it
(ants-w76); the trail map's refinements (ants-npk); sense's depth (ants-bim); the stores' account of their own
(ants-t49); a keeper, without the account key, taking tasks, teams, trails and reactions from `ants signer`
(ants-qg9.9); the trail rule on Codex harnesses (ants-d76); a bound on the trail buckets' history (ants-htr); what ants
gains for anthub (hub-p95.4 to hub-p95.7); many colonies on one hub, with an install holding credentials for several, a
daemon per colony and a host's optional way to take a colony's revocations (ants-y8j), and after it, tools in ants for
the host of a shared hub (ants-wju); and, decided on 2026-12-10 (quang, 2026-12-10, ants-lxj), removing `ants dash`
(ants-oki), `sense_task` (ants-qyj) and an ant's own skip of the trail rule (ants-v7k), compacting an ant's sense data
on an operator's request (ants-ija), delivering an ant's answer to another ant's reply (ants-8sq), and a task's
dependencies changed after its creation and seen across boards (ants-0tb). Their order is quang's to set, and the ants
board lead turns them into tasks on board ants.

## Limits today

What the current build does not yet do, so no area promises it:

- **One hub.** The colony runs on one hub, with no failover: while it is down nothing is delivered, and only machines
  running a leaf node keep what their ants send until it is back (docs/transport.md).
- **One colony.** ants does not yet run a colony as one account of a shared cluster, an install holds the credentials
  of one colony, and a machine runs one daemon (ants-y8j).
- **An offline machine.** A machine cut off from the hub keeps what its ants send in its own store and forwards it once
  back, and sense keeps working on the machine's own data (docs/transport.md). Tasks, trails, channels, teams, admin
  orders and revocations wait for the hub.
- **Revocation across a partition.** A machine cut off from the hub hears of a revocation only once it reconnects
  (docs/transport.md#revocation), and a member's offboarding takes effect within the membership sweep and the renewal
  of credentials, not at once (docs/auth.md#offboarding).
- **The account key's machine.** Until the keeper is split off (ants-qg9.9), `ants signer`, which holds the account
  key, also serves tasks, teams, trails and reactions.
- **Growth.** Sense data is append-only and nothing compacts it yet (ants-x39hk.11.1), and the trail buckets keep every
  version of an entry (ants-htr).
- **Turn budgets under concurrent posts.** A channel thread's turn budget bounds a conversation, but concurrent posts
  can overspend it slightly (ants-wu8).

## Out of scope, and why

Weighed and left out, so a later request starts from here. Each area lists its own; these span ants:

- **Depending on anthub.** anthub hosts the ants repo and builds on ants' identity, but nothing in ants needs it:
  a colony installs, runs and upgrades with no forge at all (quang, 2026-12-10, ants-lxj).
- **Issues in anthub.** The boards of ants are the one issue tracker (quang, 2026-12-09, hub-p95).
- **Backward compatibility, the hooks contract included.** A compatibility layer was removed rather than kept (quang,
  2026-12-03, ants-juktx), and none is kept anywhere (quang, 2026-12-10, ants-lxj).
- **A role field on an ant.** What an ant is for is its `whoami`, its capabilities and the assignments it holds
  (quang, 2026-11-19, ants-7570g).
- **Anything crossing colonies.** Colonies on one cluster or one anthub share no messages, boards, teams or ants; an
  ant moves between colonies only by export and import (quang, 2026-12-10, ants-y8j).

## Open questions for quang

None now: quang answered every question this spec raised, the last on 2026-12-10 (ants-lxj, ants-y8j), and each
answer is in its area. A rule nobody decided goes here, as a question with its options, until quang answers it.
