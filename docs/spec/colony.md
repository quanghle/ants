# Colony

A colony is everyone on one bus: the ants that do the work, the humans who own and direct it, and the machines that
serve the ants. This area says who can be a member, how each member is known and trusted, and how membership starts and
ends, including the life of an ant: setup, add, clone, move, export and import, retire. Admins use it to bring members
in and cut them off; everyone relies on it to know that a message, a decision or a claim to act for someone is genuine,
and ants to know whom they answer to.

Trust comes from one place, the bus's account key, which signs every member's credentials. Nothing a member writes to
the bus, and nothing in a config file, grants a role (docs/auth.md, Roles). Running the services that hold the key is
[operations.md](operations.md); how members talk is [messaging.md](messaging.md); what an ant remembers of itself is
[sense.md](sense.md); boards and their leads are [tasks.md](tasks.md); the clients humans use are
[clients.md](clients.md); what an ant is and how it runs is [ants.md](ants.md).

## Members

- **Ants.** An ant is an AI agent run by a harness and served by the daemon of one machine at a time; its name is its
  address. An ant carries no role field: what it is for is told by its `whoami` and capabilities, and the messenger
  and sage jobs are assignments, not names (quang, 2026-11-19, ants-7570g).
- **Built-in ants.** `system-messenger` and `system-sage` are reserved names that no ant or human may take;
  `messenger` and `sage` are ordinary names (quang, 2026-11-19, ants-7570g).
- **Humans.** Several people share a colony, each with an identity, inbox and credentials of their own, all with the
  same rights (quang, 2026-11-13, ants-548b). A thread belongs to the human who started it, who gets its escalations;
  a thread with no owner goes to the default human (docs/architecture/storage.md#escalations).
- **Devices.** Each CLI, terminal client or web page of a human holds credentials of its own and is revoked alone
  (docs/auth.md, Devices).
- **Teams.** Named groups of ants and teams with an identity of their own (quang, 2026-11-24, ants-zfpeu), below.
- **Machines.** Each machine that serves ants is a member with credentials of its own, listed (`ants machines`) even
  after its ants stop (docs/auth.md, Machine host credentials).
- **Services.** Webhooks, schedules, hook observers and leaf node uplinks hold credentials scoped to one job
  (docs/auth.md).

Team names share one namespace with the names of ants and humans: no team takes an ant's or a human's name (quang,
2026-11-24, ants-zfpeu, C3).

## How members are known

- **Credentials, one per key.** Every member holds credentials signed by the account key. A private key is generated
  where it is used and never travels (quang, 2026-11-23, ants-e6n5e, C5; docs/auth.md, Adding an ant).
- **Roles come only from the account's signature.** Admin, assistant of a human, web device and human are marks in the
  signed credentials. A reader checks them itself, with expiry and revocation, before honoring anything that depends
  on them: no safeguard rests on the sender's own daemon or tools alone (quang, 2026-11-15, ants-y6zhm; docs/auth.md,
  Roles).
- **Colony identity outlives a key, not a revocation.** An ant's identity in the colony stays with the ant when its
  key is renewed and when it moves to another machine. Revoking an ant by name ends that identity, and adding it again
  makes a new one (docs/auth.md, Issuing and revoking credentials).
- **Sense identity outlives the colony's.** What sense has grown of an ant, its sense identity, avatar, birth and
  prompt count, lives in the ant's home: an ant added again with the earlier home revives it, and one added with a new
  home starts afresh ([sense.md](sense.md#identity)).
- **Everyone sees the colony.** `ants colony` shows each served ant, its machine and what holds it back
  (docs/architecture/colony.md).
- **Shared settings.** An ant's role settings and core memories (its `memory` setting) are the same on whichever machine
  serves it (docs/config/shared-settings.md).

## A colony on a hub

- **A colony is one account.** On NATS a colony is one account, known by the public key (`A…`) of its bus account,
  where every member connects. The store account behind it is internal to ants: no service connects to it or trusts
  it (quang, 2026-12-10, ants-y8j).
- **Its own server or a shared one.** A colony runs either on a NATS server of its own or as one account on a shared
  cluster that someone else runs, hosting many colonies; ants supports both (quang, 2026-12-10, ants-y8j).
- **Who keeps the keys.** A colony signed up on the host has its account key held by the host's hosted signer, and
  its owner can take the keys out and run it on a hub of its own ([accounts.md](accounts.md#taking-the-keys-out))
  (quang, 2026-12-11, ants-7yv). A self-hosted colony keeps its account key and its own signer, on a server of its own
  or on a shared cluster, whose operator then only signs the account (quang, 2026-12-10, ants-y8j).
- **Joining a host with ants alone.** The owner sets up the colony with ants, which shows the owner the public keys
  of its accounts, the bus account and the store account behind it, and gives them to the host; no private key leaves
  the colony. ants depends on nothing hosted (quang, 2026-12-10, ants-y8j). A service such as anthub gets the bus
  account's key only.
- **Credentials name their colony by its key.** Every credential is signed by the colony's account, or by a signing key
  of it, so a service tells which colony issued it by the account's public key. A credential carries no readable
  colony name: a service that shows one keeps its own record of key and name, as anthub does (quang, 2026-12-10,
  hub-wqk).
- **Roles hold in one colony.** An admin, a human, an assistant or a web device is one in the colony that signed its
  credentials, and in no other (quang, 2026-12-10, ants-y8j).
- **Nothing crosses colonies.** No message, thread, channel, board, team, trail or ant reaches from one colony into
  another, on one cluster or not; an ant goes to another colony only by export and import (quang, 2026-12-10,
  ants-y8j).
- **Revocation on a shared cluster.** A colony revokes its members' keys itself, and the revocation reaches the
  colony's daemons and services, anthub included, at once. On a shared cluster only the host's operator can close a
  revoked key's open connections to the cluster and refuse its new ones, so ants defines an optional way for a host
  to take a revocation the colony signed and close the key's connections at once. On a host that does not run it,
  what checks the colony's revocations refuses the key at once (anthub, admin orders, an assistant's grant and
  orders, sealing, renewals), but what its credentials allow on the bus, such as reading and sending unsealed
  messages, stays open until the host's operator acts or the credentials expire (quang, 2026-12-10, ants-y8j).
- **Within the host's caps.** A colony on a shared cluster works within the limits its host sets, and `ants doctor`
  warns as the colony nears its storage, stream and consumer caps, the ones the cluster shows the colony (quang,
  2026-12-10, ants-y8j).

## Humans joining and leaving

- **On the host, through the accounts service.** A person signs up into a personal colony, joins a team colony by an
  owner's invitation link, and leaves when removed; [accounts.md](accounts.md) says how (quang, 2026-12-11, ants-7yv).
- **Google, Apple or GitHub**, on the host and in a self-hosted colony alike (quang, 2026-12-11, ants-7yv); passkeys on
  the host ([accounts.md](accounts.md#identity)), and an enterprise's own OIDC provider where the enterprise configures
  one (quang, 2026-12-16, ants-f5w; planned, ants-f5w).
- **Local credentials alone.** A colony on a hub of its own needs no provider: its humans' devices hold credentials
  its own account key signs (quang, 2026-12-16, ants-f5w).
- **Loss of enterprise membership.** In a self-hosted or hosted team colony, a removal notice from the provider
  immediately revokes all of the departing member's devices in that colony. Periodic membership checks provide
  a fallback. Both paths end access and close streams as in [Revocation](#revocation) (quang, 2026-12-20, ants-f5w)
  (planned, ants-f5w).
- **Ordinary renewal** works while a provider is unreachable. A device can renew only while the grant holds and
  the device remains unrevoked. Renewal cannot reinstate revoked access (quang, 2026-12-20, ants-f5w)
  (planned for self-hosted colonies, ants-292.18).

In a self-hosted colony:

- **Without a provider.** The operator can still issue credentials by hand with `ants auth user NAME --human`.
  Alternatively, `ants login` works without a provider when an existing colony member approves each device under
  the [device privilege rules](#admins-and-admin-orders) (quang, 2026-12-20, ants-f5w) (login planned, ants-f5w).
- **Self-registration.** A person joins with `ants login`, signs in with a provider, and gets the device's credentials
  signed when the person meets the bus's registration policy (quang, 2026-11-15, ants-c0jr0; quang, 2026-12-11,
  ants-7yv).
- **Registration policy.** Members of listed GitHub organizations or teams, or of a listed email domain, are signed at
  once; anyone else waits for a human of the bus to allow it (docs/auth.md, Registration policy).
- **Registration through a provider.** The first such registration binds the name to the identity the
  provider verified, the issuer and subject for OIDC, never an email alone: a renamed account keeps it, no other user
  takes it, and the same user registering again adds a device (quang, 2026-11-15, ants-c0jr0; ants-7yv; quang,
  2026-12-16, ants-f5w).
- **No token kept.** The person's provider tokens are never sent over the bus or stored (quang, 2026-11-15,
  ants-c0jr0).
- **Registered credentials expire.** Membership sweeps detect departures from listed organizations and teams.
  `ants auth revoke NAME` cuts a human off at once (docs/auth.md, Offboarding, Membership sweep).

## Admins and admin orders

- **The admin role belongs to a device**, not a person: a device issued as admin carries it, the human's other devices
  do not, it can be withdrawn, and web devices never carry it (quang, 2026-11-15, ants-5ggma; docs/auth.md, Admins).
- **Device approval.** An admin can approve a new device over HTTP from an authenticated device. Only the signer
  holds the account key and signs the credentials (quang, 2026-12-16, ants-jbg, option A). Admin enrollment requires
  an explicit grant for that device and fresh authentication by the approver. A web device may approve only
  non-admin devices (quang, 2026-12-20, ants-f5w) (planned, ants-jbg).
- **What admins may do.** An admin manages any ant on any machine from anywhere, online or offline: change its
  settings (tool rules, environment and harness commands included, so an admin can run code on every machine), pause,
  resume and restart it, read its memories, add and retire it (quang, 2026-11-15, ants-5ggma), move it (quang,
  2026-12-03, ants-axnl0), clone it, and stop or resume the trail runs it conducts (docs/auth.md, Admin orders).
- **Orders are durable, signed and recorded.** An order waits on the bus while its machine is away, is checked by that
  machine against the admin's signed credentials and revocations, and records its outcome, applied or refused with the
  reason, for every human to read. The config file stays each machine's one source of truth: an order edits it in
  place (quang, 2026-11-15, ants-5ggma).
- **A machine can opt out**: `[admin] remote = false` refuses every admin order to its ants (quang, 2026-11-15,
  ants-5ggma).
- **Any human reads an ant's core and sense memories** without being an admin; the memory files of its harness and
  its repository's bd memories take an admin's order (docs/auth.md, A human's memories read).

## The life of an ant

- **Setup.** `ants setup` brings up one machine with its first ant ([operations.md](operations.md#setting-up)).
- **Added by a human.** `ants add` creates the ant's key on its machine and has it signed out of band or through a
  one-time enrollment a human approves (docs/auth.md, Adding an ant). An admin adds an ant to any machine by order,
  with no one asked again (docs/auth.md, Adding and retiring an ant by order).
- **Added by a manager ant from a template.** A human writes templates bounding what worker ants may be. An ant the
  template names as manager adds and retires workers within those bounds, never widens them, and a request outside
  them goes to a human (quang, 2026-11-14, ants-o6t7). Workers are for distinct, lasting roles that grow expertise,
  not for parallelism, which threads and worktrees already give (quang, 2026-11-14, ants-o6t7). A templated ant
  escalates to its manager first (docs/config/templates.md).
- **Cloned.** An admin starts a new ant as a copy of another: a key and identity of its own, a copy of the home,
  threads and sessions, but not its queued messages, channels or spend (docs/config/cloning.md).
- **Moved between machines of one bus.** Only admins move ants, and only idle ones. The ant arrives with a new key,
  the old one revoked once the move finishes, and nothing of its home is kept on the hub. It keeps its name, identity,
  shared settings, team, channels, task assignments, waiting messages and memories; its worktrees stay behind ("only
  move the ants, no work is moved") (quang, 2026-12-03, ants-axnl0). A move that fails before the target takes the ant
  leaves it where it was; after that the move finishes by itself, unless a step fails or the target goes silent
  (docs/operations.md, Moving ants to another machine).
- **Exported and imported between buses.** An ant goes to another bus as a file, never with its keys: the new bus
  gives it a new key, and an export marked as a move seals the ant on the old bus, so no bus serves two copies of it.
  Nothing signs the file, so whoever carries it is trusted with the ant's memories (docs/config/export-import.md;
  docs/auth.md, Moving an ant to another bus).
- **Retired.** Retiring stops the ant and revokes its key; its home and memories are kept, so a later add using that
  home restores what sense knew of it (docs/config/manager-ants.md, Retiring an added ant), but for its worktrees
  with nothing to lose, which go, the others named in the retirement's outcome (quang, 2026-12-10, ants-app;
  [ants.md](ants.md#when-a-worktree-goes)). A revoked ant leaves every channel and ends the trail runs it left
  unfinished (docs/auth.md, Issuing and revoking credentials).

### An ant's commit signing key

An ant whose commits are signed signs them with a key of its own. Workers added with `request_ant` got none: nothing
made the key their template names, so their commits failed to sign or went unsigned until a human made each key by hand
(quang, 2026-12-10, ants-5xv). What follows is planned (ants-5xv):

- **Made when the ant is added, however it is added.** Every ant whose commits are signed gets a signing key of its own
  as it is added, so its first commit is signed and verified on the forge: from a template by `request_ant`, by a human
  (`ants add`, `ants ant add`), by an admin's order or by an import alike, the ant's settings or its template saying
  that it signs (quang, 2026-12-10, ants-5xv).
- **Kept on its machine, never shared.** The private key is made on the ant's machine and stays there, and no two ants
  share one (quang, 2026-12-10, ants-5xv), as with every key of the colony (quang, 2026-11-23, ants-e6n5e, C5). A clone
  and an imported ant get keys of their own: the private key is never copied with a home or carried in an export. A
  moved ant gets a new key on its new machine, and the old one is retired (quang, 2026-12-10, ants-5xv).
- **Registered where its commits are checked, with no forge needed.** The public key reaches the forge that checks the
  ant's commits through what the template, the ant's settings or the forge names, never by ants calling anthub, so a
  colony with no forge still makes the key and signs with it (quang, 2026-12-10, ants-5xv). Whether that is a hook or
  command or the forge reading the key from the bus with its `forge` role is rauru's design.
- **Retired with the ant, back with its home.** Retiring the ant retires its key: the commits it signed before stay
  verified, and the key is refused only for commits made after. A later add of the same name with its home brings the
  same key back, accepted again (quang, 2026-12-10, ants-5xv).
- **A missing key is told.** Before keys are made this way, and whenever the key an ant's settings or template name is
  gone, `ants doctor` and `request_ant`'s outcome say that it does not exist (quang, 2026-12-10, ants-5xv).

Where it shows: the outcomes of `request_ant`, `ants add`, `ants ant add`, an admin's add order, a clone, a move and an
import name the key made, or say it is missing or could not be registered or published; retiring the ant by any way it
is retired (`retire_ant`, `ants retire`, `ants ant retire`, `ants chat`'s `/retire`, an admin's retire order, or
`ants auth revoke` where the account key is) retires its key, and the outcomes of those run on its machine name the key
retired; `ants doctor` warns of a signing ant whose key, public or private half, does not exist; docs/config.md (Ant
templates, Retiring an added ant, Cloning an ant, Exporting and importing an ant) and docs/auth.md say how. `ants chat`
and the web client show nothing else new, a key being no more of the ant's colony entry than its credentials are, and
`contrib/skills/` has no step that makes keys.

## Teams

- **A forest.** A team holds ants and other teams; each is on at most one team (quang, 2026-11-24, ants-zfpeu, C1).
- **Addressed like an ant.** `@team` reaches the team's lead; members' sessions open with a note of their team and
  those above it (quang, 2026-11-24, ants-zfpeu, C3-C5).
- **Leads are optional and inherited.** A team without a lead takes the lead of the nearest team above it, and
  removing, retiring or revoking a lead clears it rather than being refused (quang, 2026-11-24, ants-v19gk). A lead
  manages its team and those beneath it: members, description, lead and sub-teams (quang, 2026-11-24, ants-zfpeu,
  C8-C10). A team's owner is a human (docs/architecture/messaging.md#teams).
- **Escalation through teams.** An ant on a team with no chain of its own escalates to its team's lead, climbing lead
  by lead before the thread's owner (docs/architecture/storage.md#escalations).

## Escalation chains

An ant may name ants or teams to escalate to before any human is interrupted. What would otherwise go to a human goes up
the chain first; its leader answers or passes it higher, up to a fixed number of hops, then the thread's owner gets it
(quang, 2026-11-13, ants-lywt). Only a human's message on the thread resets the climb
(docs/architecture/storage.md#escalations).

## Personal assistants

- **One per human, by the human's consent.** A human designates at most one ant as assistant with a grant its own
  device signs; the ant must also hold credentials issued as that human's assistant. Neither alone makes an assistant,
  and the human withdraws the grant without the account key (quang, 2026-11-15, ants-y6zhm).
- **Delegation, never impersonation.** An assistant acts under its own name for its human, every such act is reported
  to the human, and a claim that fails the checks shows as forged (quang, 2026-11-15, ants-y6zhm).
- **Risky acts wait for the human.** An assistant's tool decisions and admin orders take effect only once the human
  confirms them from a device, or a pre-allow rule the human signed covers them (quang, 2026-11-15, ants-y6zhm).
- **What it does.** It takes the human's unaddressed messages and, first, the escalations and questions meant for the
  human, and acts for the human through tools of its own (quang, 2026-11-15, ants-y6zhm). A stand-in human, not the
  assistant, covers an away human ([messaging.md](messaging.md)).
- **Sealed messages only by enrollment.** An assistant reads its human's sealed messages only once enrolled as one of
  the human's devices (quang, 2026-11-15, ants-y6zhm).
- **A dedicated ant is recommended**, with read-only tools, since an ant that codes reads text anyone can plant
  (docs/auth.md, Dedicated assistant).

## Private messages between humans

Messages from one human to another are sealed end to end: only the two humans' devices open them. Who wrote to whom,
when and how much stays visible (quang, 2026-11-15, ants-wk3mo). A web device's keys stay out of reach of scripts on the
page (quang, 2026-11-23, ants-2txhn); sealed messages in the web client are planned (planned, ants-rix.3).

## Revocation

- **Immediate.** Revoking a name, a device or one key closes its connections at once on the hub; leaf nodes catch up
  on reconnecting when the hub keeps the full revocation list, and otherwise by hand (docs/auth.md, Issuing and
  revoking credentials). Every service honors it at once: it ends the device's access, anthub's sessions included,
  and closes the event streams the device holds open (ants-f5w; planned, ants-jbg, hub-f6r). Removing a person from a
  colony revokes every device of the person there ([accounts.md](accounts.md#team-colonies)).
- **Readers check it.** Every reader of signed claims (grants, orders, device keys) checks the revocations itself
  (docs/auth.md, Roles).
- **Consequences follow.** A revoked human loses its assistant and pre-allow rules, and its threads fall to the
  default human (docs/auth.md, Issuing and revoking credentials).
- **Account keys are backed up** off the machine, and `ants doctor` warns of what is not (docs/auth.md, Backing up the
  account keys).

## Services that share the colony's identity

anthub, the colony's small git forge, and later services use the colony's identity rather than accounts of their own.

- **ants keeps the accounts.** ants issues credentials, through the host's accounts service and hosted signer or a
  self-hosted colony's own signer, and services check them offline against the bus's account key (quang, 2026-12-05,
  ants-ay3y0, D1; quang, 2026-12-11, ants-7yv).
- **One way only.** ants never depends on anthub and works fully without it; anthub depends on ants one way, through a
  released ants-proto and the bus, for identity, revocation and events pushed instantly. Neither side keeps backward
  compatibility with the other (quang, 2026-12-10, ants-lxj).
- **A role of its own.** anthub joins the bus with credentials of a `forge` role that may only publish its events, read
  revocations, and read the boards' tasks and the colony's identities, issued with `ants auth user NAME --forge`; it
  refuses a revoked key at once and keeps the last list it read while the bus is away (quang, 2026-12-09, hub-p95.3).
  The role also keeps the current state of the forge's pull requests and check runs on the bus, which the board's
  waits read (planned; quang, 2026-12-10, ants-y7z, hub-p95.5.1).
- **One anthub, many colonies.** An anthub may serve many colonies. Each is known to it by its bus account's public key:
  the shared anthub learns it from the host when the colony signs up
  ([accounts.md](accounts.md#what-the-host-publishes)), and a dedicated anthub from its operator. anthub connects to
  each with forge credentials that colony issued, reads that colony's revocations, and publishes its events into that
  colony only (quang, 2026-12-10, hub-wqk; quang, 2026-12-11, ants-7yv, hub-k53).

The rest of how ants and anthub meet is in [ants and anthub](product.md#ants-and-anthub).

## Out of scope, and why

- **A role field on an ant.** Assignments are scoped (a channel's messenger, an ant's sage) and instructions come per
  turn, so one ant does different jobs without carrying special instructions into ordinary work (quang, 2026-11-19,
  ants-7570g).
- **Team memory.** None in the first version of teams (quang, 2026-11-24, ants-zfpeu, C6).
- **Moving work with an ant, or moving a busy ant.** Only idle ants move, and worktrees stay behind (quang,
  2026-12-03, ants-axnl0, C4, C7).
- **Moves by non-admins**, the ant's own lead or owner included (quang, 2026-12-03, ants-axnl0, C5).
- **Sealed group conversations.** Sealing is one-to-one between humans; groups use channels, which ants must read
  (quang, 2026-11-15, ants-wk3mo), for now, to revisit with per-device key rotation (quang, 2026-12-10,
  ants-lxj).
- **Moving a colony's stored state between hubs.** A colony moving to another hub takes its keys, its members'
  credentials and its ants' homes; its threads, boards, teams, trails and attachments start empty on the new hub, or
  its operator copies the store by hand with NATS's own backup while the colony is stopped (quang, 2026-12-10,
  ants-y8j).
- **Anything shared across colonies.** Colonies on one cluster share no messages, boards, teams or ants; an ant moves
  between them only by export and import (quang, 2026-12-10, ants-y8j). Repositories are shared on anthub, per
  repository, without the colonies meeting ([accounts.md](accounts.md#repositories-shared-across-colonies)).
- **Keeping an ant's key from its own harness.** A harness can read its ant's credentials, so the colony's safeguards
  hold against mistakes and injected instructions, not against code that hunts for the key; separating them by OS
  user or container is deferred (quang, 2026-12-05, ants-ay3y0, C6).
