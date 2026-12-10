# Roadmap

What is decided and not yet built, what the current build does not do, and what is still open for quang.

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
dependencies changed after its creation and seen across boards (ants-0tb); and, decided the same day, the keys that
answer a person wait, `ants reply TASK TEXT` among them (quang, 2026-12-10, ants-gt0), the board's owner and an admin
answering a person or input wait for anyone of the board (quang, 2026-12-10, ants-gt0, ants-niz), and a signing key
of its own for every ant whose commits are signed (quang, 2026-12-10, ants-5xv). Their order is quang's to set, and the
ants board lead turns them into tasks on board ants.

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
- **One forge on the bus.** A colony's waits read the state of one bus forge: a second anthub, or another forge
  keeping state on the same colony's bus, is not supported. GitHub and Forgejo waits are unaffected, as they go through
  trails (quang, 2026-12-10, ants-y7z).
- **The account key's machine.** Until the keeper is split off (ants-qg9.9), `ants signer`, which holds the account
  key, also serves tasks, teams, trails and reactions.
- **Growth.** Sense data is append-only and nothing compacts it yet (ants-x39hk.11.1), and the trail buckets keep every
  version of an entry (ants-htr).
- **Answering a person wait.** Only a direct message by the person on the attempt's thread ends a `person` wait: a
  channel post there and an answer to a question asked there leave it armed until its deadline (ants-gt0). Only the
  person named answers it, and only that person or a lead of the board supplies input: the board's owner and an admin
  cannot answer for them (ants-niz).
- **Turn budgets under concurrent posts.** A channel thread's turn budget bounds a conversation, but concurrent posts
  can overspend it slightly (ants-wu8).

## Open questions for quang

A rule nobody decided goes here, as a question with its options, until quang answers it.

- **A question and its wait as one thing** ([tasks](tasks.md#waits), ants-gt0). Should `ask_human` with a task set
  the attempt's `person` wait on the human asked, so asking and waiting are one call? Options: (a) yes, `ask_human`
  takes the task and parks it on the answer; (b) no, the ant asks, then calls `task_wait`, as today.
