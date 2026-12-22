# Roadmap

What is decided and not yet built, what the current build does not do, and what is still open for quang.

## What is planned

- **After 0.17** the [CLI and service install separately](operations.md#what-runs-where). The CLI and Web
  move to [HTTP and resumable SSE](clients.md#remote-clients) first. [anthub](product.md#ants-and-anthub)
  leaves the bus last (quang, 2026-12-16, ants-jbg, quang, 2026-12-20, ants-jbg.1).

Work quang has decided and the team has not finished, each area marking its part as planned with the task that carries
it: the web client's first version and its way to parity with `ants chat` (ants-8u0, ants-rix); the web client released
and hosted by ants-web on its own (web-c8k's follow-ups); the board's pilot and the questions asked again after it
(ants-w76); the trail map's refinements (ants-npk); sense's depth (ants-bim); the stores' account of their own
(ants-t49); a keeper, without the account key, taking tasks, teams, trails and reactions from `ants signer`
(ants-qg9.9); a bound on the trail buckets' history (ants-htr); what ants gains for anthub (hub-p95.4 to hub-p95.7);
tools in ants for the host of a shared hub (ants-wju); and, decided on 2026-12-10 (quang, 2026-12-10, ants-lxj),
removing `ants dash` (ants-oki), `sense_task` (ants-qyj) and an ant's own skip of the trail rule (ants-v7k), compacting
an ant's sense data on an operator's request (ants-ija) and delivering an ant's answer to another ant's reply
(ants-8sq); and, decided the same day, the board's owner and an admin answering a person or input wait for anyone of the
board (quang, 2026-12-10, ants-gt0, ants-niz), a signing key of its own for every ant whose commits are signed (quang,
2026-12-10, ants-5xv), and a prompt showing no progress reported, then cancelled (quang, 2026-12-10, ants-c4u); and
signing up on the host with Google, Apple or GitHub into a personal colony, team colonies and what the host publishes
for repositories shared on anthub, with the accounts service, the hosted signer and ants-web's pages for them (quang,
2026-12-11, ants-7yv; anthub's hub-k53); and an ant's fallbacks taking over while its model is not available (quang,
2026-12-13, ants-6q9, ants-g15); and milestones that focus a board's dispatch on one goal, shared across boards with
per-board release targets (quang, 2026-12-14, ants-nu3); and release notes starting at the latest published release
(quang, 2026-12-14, ants-u0i.2, ants-1h1); and jobs waited on with no polling, on ants' built-in runner and, where
configured, on forage, the colony's scheduler (quang, 2026-12-16, ants-fk5.2, ants-7fe, the ants-fk5 epic). Their order
is quang's to set, and the ants board lead turns them into tasks on board ants.

## Limits today

What the current build does not yet do, so no area promises it:

- **One hub.** The colony runs on one hub, with no failover: while it is down nothing is delivered, and only machines
  running a leaf node keep what their ants send until it is back (docs/transport.md).
- **No sign-up.** There is no host to sign up on yet: no accounts service, hosted signer or sign-in with Google or
  Apple, and a colony is set up by its operator (ants-7yv).
- **An offline machine.** A machine cut off from the hub keeps what its ants send in its own store and forwards it once
  back, and sense keeps working on the machine's own data (docs/transport.md). Tasks, trails, channels, teams, admin
  orders and revocations wait for the hub.
- **Revocation across a partition.** A machine cut off from the hub hears of a revocation only once it reconnects
  (docs/transport.md#revocation). With enterprise OIDC, a removal notice triggers immediate revocation and periodic
  membership checks cover missed notices ([colony](colony.md#humans-joining-and-leaving))
  (quang, 2026-12-20, ants-f5w) (planned, ants-f5w).
- **One forge per colony.** A colony's waits use the state supplied to ants by one forge. GitHub and Forgejo
  waits still go through trails (quang, 2026-12-10, ants-y7z, quang, 2026-12-20, ants-jbg.1).
- **The account key's machine.** Until the keeper is split off (ants-qg9.9), `ants signer`, which holds the account
  key, also serves tasks, teams, trails and reactions.
- **Growth.** Sense data is append-only and nothing compacts it yet (ants-x39hk.11.1), and the trail buckets keep every
  version of an entry (ants-htr).
- **Answering for someone else.** Only the person named answers a `person` wait, and only that person or a lead of the
  board supplies input: the board's owner and an admin cannot answer for them (ants-niz).
- **A silent prompt.** A prompt whose harness hangs without progress runs until `prompt_timeout`, and nobody is told
  (ants-c4u).
- **Turn budgets under concurrent posts.** A channel thread's turn budget bounds a conversation, but concurrent posts
  can overspend it slightly (ants-wu8).

## Open questions for quang

A rule nobody decided goes here, as a question with its options, until quang answers it.

- **A question and its wait as one thing** ([tasks](tasks.md#waits), ants-gt0). Should `ask_human` with a task set
  the attempt's `person` wait on the human asked, so asking and waiting are one call? Options: (a) yes, `ask_human`
  takes the task and parks it on the answer; (b) no, the ant asks, then calls `task_wait`, as today.
- **Handle renames** ([accounts](accounts.md#persons-and-handles), ants-7yv). Can a person change the handle that
  names the personal colony and its repositories on anthub? Options: (a) never; (b) yes, the old handle reserved for
  the person and the old addresses redirected for a time; (c) yes, the old handle freed at once. As a handle is
  also the person's name in each hosted colony, (b) and (c) either part that name from the handle or move the
  colony's records to the new name.
- **Team colony roles** ([accounts](accounts.md#team-colonies), ants-7yv). Proposed: the creator is the owner and may
  make other humans owners; only owners make invitation links and remove humans; any human may pair an admin terminal,
  as in a self-hosted colony, where admin is per device. Options: (a) as proposed; (b) owners alone hold admin
  devices; (c) one owner only.
- **Invitation links** ([accounts](accounts.md#team-colonies), ants-7yv). Proposed: one person per link, expiring
  after 7 days, withdrawable by an owner until used. Options: (a) as proposed; (b) a link several people may use until
  it expires.
- **Deleting a colony or a person** ([accounts](accounts.md#trust-and-limits), ants-7yv). Options: (a) at once; (b)
  after 30 days, during which the owner can undo it and the colony is stopped.
- **A person with no sign-in left** ([accounts](accounts.md#devices-and-terminals), ants-7yv). A person who loses
  every linked provider account and every passkey can no longer sign in. Can only a device still signed in link a
  new provider, or can the host bind one by hand after its own checks?
- **The self-hosted registration policy** ([colony](colony.md#humans-joining-and-leaving), ants-7yv). Team colonies on
  the host admit no email domain. Does a self-hosted colony keep its grants by GitHub organization or team and by
  email domain, and does a Google Workspace domain count as one? Options: (a) all kept, Google Workspace domains
  included; (b) GitHub grants kept, email domains dropped; (c) only approval by a human of the colony.
