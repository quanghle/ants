# Accounts

A person with no ants, no colony and no credentials opens the hosted page, signs in with Google, Apple, GitHub or a
passkey, and comes out owning a personal colony that only that person reaches. Team and enterprise colonies have several
humans. Repositories are shared between colonies one at a time, by invitation on anthub, and the colonies stay separate
(quang, 2026-12-11, ants-7yv). This area says how a person signs up and is known, how colonies are created on the host,
how team colonies take their humans, what the host publishes for services such as anthub, the limits that keep one
colony from another, and what the host must set up outside ants. None of it is built yet (planned, ants-7yv).

Who is in a colony and how members are trusted once in is [colony.md](colony.md); the web page is
[clients.md](clients.md#the-web-client); running the host is [operations.md](operations.md); how repositories are
shared, their visibility, invitations and contributors' rights are anthub's (hub-k53, anthub's `docs/spec/sharing.md`).

## Identity

ants manages identity natively, and an external OpenID Connect (OIDC) provider is optional (quang, 2026-12-16,
ants-f5w):

- **Local credentials alone.** A colony on a hub of its own, one person's or many's, works with credentials its own
  account key signs, with no provider and nothing hosted (quang, 2026-12-16, ants-f5w).
- **No identity server or vendor required.** Nothing in ants needs an identity server or vendor of its own or another's
  to run (quang, 2026-12-16, ants-f5w).
- **Operation and ordinary renewal continue during a provider outage.** In every colony, ordinary renewal depends
  on the device's standing in the colony and never restores revoked access. Membership checks run separately
  ([colony.md](colony.md#humans-joining-and-leaving)) (quang, 2026-12-16, ants-f5w) (quang, 2026-12-20, ants-f5w)
  (planned for self-hosted renewal, ants-292.18).
- **On the host, the accounts service** links identities, enrolls devices and recovers persons, with Google, Apple,
  GitHub and passkeys (quang, 2026-12-16, ants-f5w).
- **Enterprise OIDC is optional** for self-hosted colonies and hosted team colonies. On the host, a team colony's
  owner configures the issuer in the accounts service for that colony alone (quang, 2026-12-20, ants-f5w)
  (planned, ants-f5w).
- **Linked by verified identity, never by email.** A person's id is stable. An external account is linked to the
  person by the identity its provider verified, the issuer and subject for OIDC, never by an email address alone
  (quang, 2026-12-16, ants-f5w).
- **Established libraries.** Protocols and cryptography (OIDC, OAuth, JWT, passkeys, signatures) go through
  established libraries, not code of ants' own (quang, 2026-12-16, ants-f5w).
- **One sign-in, each service its own access.** A person signs in once, the same way, for ants and for anthub. Each
  service authenticates the person's devices, authorizes its own resources and revokes its own access: ants by the
  device's key on every request, keeping no session; anthub by sessions of its own (quang, 2026-12-16, ants-f5w).
  Access one service grants is never honored by another, and a device's credentials are of one colony: they reach
  another colony's resources only through the service's own grants, as anthub's sharing does
  ([Repositories shared across colonies](#repositories-shared-across-colonies)) (ants-f5w).
- **Forage stays apart.** Forage keeps signed principals of its own and knows nothing of ants' or anthub's identities
  (quang, 2026-12-16, ants-f5w).

## The host and its parts

The host is whoever runs the shared hub that colonies sign up on, with the services below, all of them ants (quang,
2026-12-11, ants-7yv). ants still needs nothing hosted: a colony on a hub of its own works fully without the host
([Self-hosted colonies](#self-hosted-colonies)).

- **The identity check** serves sign-up, linking a provider or passkey, pairing, accepting an invitation, recovery
  and irreversible actions ([Devices and terminals](#devices-and-terminals)). The accounts service checks identity
  independently of ordinary renewal (quang, 2026-12-11, ants-7yv). During an outage a person can sign in with another
  linked provider or a passkey (quang, 2026-12-16, ants-f5w). Enterprise membership checks are separate from sign-in
  (quang, 2026-12-20, ants-f5w).
- **The accounts service** keeps the persons, their handles and the providers linked to them, creates and deletes
  colonies, keeps team colonies' humans and their invitation links, handles recovery and the host's quotas, and
  publishes what services need to know ([What the host publishes](#what-the-host-publishes)) (quang, 2026-12-11,
  ants-7yv).
- **The hosted colony signer** holds the account key of every colony signed up on the host and signs its members'
  credentials, renewals, enrollments and revocations, for one colony at a time. The keys are kept encrypted, and one
  colony's key never signs for another (quang, 2026-12-11, ants-7yv).
- **The colony's keepers** (tasks, teams, trails, reactions) hold no account key (ants-7yv).
- **The operator's root key stays offline.** Only a signing key of the operator is online, held by a service of the
  host that nothing public reaches, to create, change and delete colonies' accounts on the hub (ants-7yv).

## Signing up

- **One page for every hosted colony.** Every colony on the host is reached at one shared origin, the colony named in
  the path (quang, 2026-12-11, ants-7yv). Google and Apple accept sign-in only from origins registered with them, and a
  new colony never waits for a restart of the hub.
- **The host's domains.** `https://anthubai.com` is that origin: the host's product, its page, sign-in and API (quang,
  2026-12-17, ants-jbg). Passkeys are bound to this domain. Changing it invalidates existing passkeys and can
  lock out a person with no other sign-in method (quang, 2026-12-16, ants-f5w).
  Its root shows the marketing homepage to a visitor signed out and the dashboard to a person
  signed in (quang, 2026-12-17, web-lyn). After enrollment the browser sets a fixed, identifier-free, host-only
  cookie with `Secure`, `SameSite=Lax` and `Path=/`. At `/` this hint selects the dashboard or marketing page without
  asking the accounts service. A stale hint grants no access. Every read and write still needs authorization, and
  shared caches hold no private data. With a missing or blocked cookie an enrolled device reaches the app
  from the marketing homepage, with no redirect loop and no new enrollment
  (quang, 2026-12-17, web-lyn). Untrusted content, such as raw files, uploads, previews and artifacts, is served only
  from `anthubusercontent.com`, a site apart with no login and no application cookies, out of storage that stays
  private (quang, 2026-12-17, ants-jbg). `anthub.dev`, its subdomains included, is reserved and serves nothing (quang,
  2026-12-17, ants-jbg).
- **Sign-in is bound to the browser's key.** The page starts signing in with its device's public key, and the result
  is redeemed once, by proof that the page holds that key, so a code caught on its way back cannot sign credentials
  for another key (ants-7yv).
- **Google, Apple, GitHub or a passkey** (quang, 2026-12-11, ants-7yv; quang, 2026-12-16, ants-f5w). A passkey is
  kept by the person's device or password manager for the host's origin; the accounts service keeps only its public
  key (ants-f5w).
- **A personal colony at sign-up.** A first sign-in makes a person, the handle the person picks, and the person's
  personal colony, named by the handle; the browser becomes the person's first device in it (quang, 2026-12-11,
  ants-7yv). Only that person is a human of a personal colony: it takes no other humans, and it never becomes a team
  colony (quang, 2026-12-11, ants-7yv).
- **No token kept.** The provider's tokens are used once, for the identity check, and never sent over the bus or kept
  (quang, 2026-11-15, ants-c0jr0; ants-7yv).

## Persons and handles

- **A person, not an email.** A person is known by an id the accounts service gives at sign-up, never reused. It stays
  the same across the person's providers, passkeys, the handle's renames and the colonies the person belongs to. A
  provider's account is bound to the person by the identity the provider verified, its issuer and subject for OIDC
  and its stable id of the user for GitHub, never by an email address alone: Apple relays addresses, and an address
  changes hands (ants-7yv; quang, 2026-12-16, ants-f5w). Two sign-ins with the same email address and different
  verified identities are two persons until the person links them.
- **One handle, one namespace.** A handle is unique on the host, and handles and team colonies' names share one
  namespace: anthub's repositories are `<handle>/<repo>` and `<team>/<repo>` (quang, 2026-12-11, ants-7yv). A person's
  name in every hosted colony the person belongs to is the handle (ants-7yv).
- **Reserved names.** The page's own paths (signing in and its return, pairing, invitations, settings, a new colony),
  the names ants reserves for its own members in every colony, the built-in ants' among them
  ([colony.md](colony.md#members)), as a handle becomes a member name there, and anthub's reserved names are never a
  handle or a team's name: the accounts service keeps the list, and the page and anthub honor it (ants-7yv). Anthub's
  marketing routes on the shared origin, `features`, `pricing`, `enterprise`, `security` and `blog`, are never a new
  handle, colony or team, but an owner already holding one keeps it, and repository names stay free of them (quang,
  2026-12-17, ants-ngx).
- **Several providers and passkeys.** A person may link Google, Apple, GitHub and passkeys to the one person, and
  unlink one while another remains (ants-7yv; quang, 2026-12-16, ants-f5w). Linking one takes an identity check with
  it, which binds it to the person (ants-292.1).

## Devices and terminals

- **The browser is a device** of the person in each colony it opens, with a key that never leaves it, as every web
  device's ([clients.md](clients.md#the-web-client)).
- **A non-admin terminal pairs with the page.** `ants login` creates a local key and shows a short code and link.
  The person approves pairing on a signed-in page and the terminal gets credentials. This works for every
  provider (Apple has no sign-in for devices without a browser) and needs no bootstrap credentials (ants-7yv).
- **The page may approve only non-admin devices.** Admin enrollment requires an explicit grant for that device
  and fresh authentication by the approver, even from an admin terminal
  ([colony.md](colony.md#admins-and-admin-orders)) (quang, 2026-12-20, ants-f5w).
- **Irreversible actions take a fresh identity check.** Taking a colony's keys out, deleting a colony, deleting the
  person and unlinking a provider each need an identity check completed within minutes of the action: a page left open
  cannot do them on its own (quang, 2026-12-15, ants-292.1). Unlinking a passkey needs one too (ants-28d.1). Any
  host-wide provider or passkey linked to the person serves for the check, so one provider's outage does not stop a
  person who has another (ants-292.16).
- **Renewals never ask the provider.** A device renews while its key is unrevoked and its person still belongs to the
  colony (quang, 2026-12-11, ants-7yv).
- **Recovery is a new sign-in.** A person who lost every device signs in again with a linked provider or passkey,
  which revokes nothing by itself, and pairs a new device; the lost ones are revoked from the device list (ants-7yv;
  quang, 2026-12-16, ants-f5w).

## Team colonies

- **Created on the page.** A signed-in person creates a team colony, named from the host's namespace, and becomes its
  owner (quang, 2026-12-11, ants-7yv).
- **Humans join by invitation link.** An owner makes a link that expires; whoever opens it signs in and becomes a
  human of the colony. No one is admitted by an email domain (quang, 2026-12-11, ants-7yv).
- **Leaving.** An owner removes a human, or the human leaves: every device of that human in the colony is revoked at
  once, and the colony's membership record drops the person (ants-7yv).
- **A team colony keeps an owner.** The sole owner of a team colony that has other humans can neither leave it nor ask
  to be deleted until another owner is named (quang, 2026-12-15, ants-292.1). Of the humans who remain
  in such a colony, the one in it longest becomes its owner when a host-wide sign-in provider reports the sole owner's
  account deleted, as Apple does (quang, 2026-12-15, ants-292.1), or when the colony's enterprise removes the sole
  owner (quang, 2026-12-29, ants-jas).
- **Enterprises on a hub of its own** set a team colony up with `ants auth` and `ants signer`, as a self-hosted colony
  (quang, 2026-12-11, ants-7yv).

## Repositories shared across colonies

Sharing is anthub's, per repository: its owner invites a person, and the ants of the colony the person accepts into
contribute from that colony, which never joins the owner's (quang, 2026-12-11, ants-7yv, hub-k53). The owner names
the person by handle (ants-7yv). What ants gives it:

- **Every ant of the accepting colony** gets the invitation's role; no ant is tied to a human for it (quang,
  2026-12-11, ants-7yv).
- **The person vouched for by the host.** The person accepts with credentials of the person's own colony, which
  name the person; anthub honors the claim only when the host's membership record of that colony lists the person, so a
  colony's own key cannot claim someone else (ants-7yv).
- **Only colonies on the shared anthub** can invite or be invited (quang, 2026-12-11, ants-7yv, hub-k53). Only the
  host vouches for persons, so a dedicated anthub has no invitations between the colonies it serves, and a self-hosted
  colony invites no one and is invited nowhere; public repositories stay readable by anyone (hub-k53).

Inside ants nothing crosses colonies: no message, thread, board, team, trail or ant
([colony.md](colony.md#a-colony-on-a-hub)).

## What the host publishes

The host publishes a signed directory. anthub reads the directory and follows changes through ants HTTP and
SSE with read-only access separate from each colony's forge credentials (planned, quang, 2026-12-20, ants-jbg.1).
ants never calls anthub (quang, 2026-12-10, ants-lxj). The directory covers the following records (ants-7yv).

- **The handle directory**, handle to person id.
- **Each colony's membership record**: the persons of its humans, with each one's name in the colony and role.
- **Colonies' lifecycle**: a colony created, with its name, its bus account's public key, whether personal or team, and
  the forge credentials the new colony signed for each service the host registered, by the service's public key, so no
  private key travels; the same credentials signed afresh before they expire, and when the service's role changes or its
  registered key does; a colony deleted; a person deleted; a membership changed.

These records are signed by a key of the accounts service that readers pin, and carry no email, provider id, token or
private key. A reader keeps the last it read and goes on while the host is out of reach (ants-7yv).

## Taking the keys out

The owner of a hosted colony can take its account keys out and run it on a hub of its own; the host then forgets them
and the colony leaves the host (quang, 2026-12-11, ants-7yv): as when a colony is deleted, the host removes its accounts
from the shared hub and publishes its departure, so services drop it and its invitations lapse (ants-7yv). A colony that
has left the host has no account on the shared anthub, so it no longer shares repositories there (quang, 2026-12-11,
hub-k53).

## Self-hosted colonies

Signing up is the main path, and a colony on a hub of its own stays, for enterprises and local use: its operator sets it
up with `ants setup` or `ants auth`, keeps its keys and runs its own `ants signer`
([colony.md](colony.md#a-colony-on-a-hub)) (quang, 2026-12-11, ants-7yv). Its humans register with Google, Apple or
GitHub, as on the host, with an OIDC provider of the enterprise's own, or with no provider, their credentials issued by
the colony itself ([colony.md](colony.md#humans-joining-and-leaving)) (quang, 2026-12-16, ants-f5w). Apple signs a
person in only in a browser that returns to an HTTPS address on a domain registered with Apple, so a self-hosted colony
offering Apple serves one, its page's or its signer's, and `ants login` with Apple pairs through it rather than over the
bus alone (ants-7yv). It has no handles and no person ids, and does not share repositories on the shared anthub, which
serves only colonies signed up on the host (quang, 2026-12-11, ants-7yv, hub-k53); a dedicated anthub of its own serves
it. Today's colonies get no migration: moving one onto the host is a one-off for later (quang, 2026-12-11, ants-7yv).

## Trust and limits

- **The host can sign for a hosted colony.** The hosted signer holds the colony's account key, so the host is trusted
  with it as the operator of a self-hosted colony is; an owner who will not trust the host takes the keys out
  (ants-7yv).
- **Colonies stay apart** on the shared hub, each one account the others never reach
  ([colony.md](colony.md#a-colony-on-a-hub)).
- **Within the host's caps.** The host sets each colony's limits (storage, streams, consumers, connections), and
  `ants doctor` warns as the colony nears them ([colony.md](colony.md#a-colony-on-a-hub)).
- **Sign-up is limited.** A person has at most one personal colony, made at sign-up (quang, 2026-12-15, ants-292.1);
  how many team colonies a person may create, and how fast sign-ups are taken, is the host's to set (ants-7yv).
- **Deleting a colony.** Its owner deletes it: the host revokes its members, removes its account from the hub and its
  stored state, and publishes its deletion, which ends its account on the shared anthub (ants-7yv). A personal colony's
  owner can delete it without deleting the person: the person and the handle stay, and no new personal colony is made
  for the person, nor after its keys are taken out (quang, 2026-12-15, ants-292.1).
- **Enterprise account deletion.** When the issuer configured for a team colony reports account deletion, the
  host treats the notice as loss of membership in that colony alone. The person's personal colony and membership
  in other team colonies stay intact (quang, 2026-12-20, ants-f5w). A sole owner's place is taken as
  [Team colonies](#team-colonies) says.
- **Deleting a person.** When a person requests deletion or a host-wide sign-in provider reports account deletion,
  the host deletes the personal colony, removes the person from every team colony and publishes the deletion
  (quang, 2026-12-11, ants-7yv). A team colony with other humans whose sole owner
  the person is gets another owner first ([Team colonies](#team-colonies)).
- **The host's view.** The host sees each colony's name, owner, size and use against its caps, never its messages or
  repositories (ants-7yv).

## Outside setup

What the host registers outside ants, and where each secret lives (ants-7yv):

- **Google**: an OAuth client for the shared origin. Its client id is public; its secret is the accounts service's.
- **Apple**: an Apple Developer Program membership, an App ID with Sign in with Apple, a Services ID with the shared
  origin's domain and return address registered, and a Sign in with Apple private key; the key is the accounts
  service's, and Apple's notices of deleted accounts go to it.
- **GitHub**: an OAuth app for the shared origin; its secret is the accounts service's.
- **The host's keys**: the operator's root key offline, the operator's signing key with the host's service that holds
  it, the accounts service's record-signing key with the accounts service, and colonies' account keys encrypted with
  the hosted signer.

A self-hosted colony whose humans sign in with Google, Apple or GitHub registers its own clients the same way, with
the secrets on its `ants signer`'s machine.

## Where it shows

- **CLI.** `ants login` pairs a terminal with the page for a hosted colony, and registers through the colony's signer
  for a self-hosted one; taking a colony's keys out is a command of the owner's. `ants auth` and `ants signer` stay for
  self-hosted colonies.
- **`ants chat`.** Nothing new: it opens a colony with the credentials `ants login` wrote.
- **The web client.** ants-web handles sign-up and sign-in, colonies, team creation, invitation links, pairing
  non-admin terminals, devices, linked providers and deletion of a colony or person.
- **MCP tools.** None: signing up and joining are a human's, never an ant's.
- **Admin orders.** None: humans join and leave through the accounts service, not by order.
- **`ants doctor`.** Checks a hosted colony's credentials and the host's caps as for any colony on a shared hub.
- **Docs.** `docs/auth.md` gains the hosted colony; `contrib/skills/` gains nothing, as no ant signs anyone up.

## Out of scope, and why

- **An identity server of another vendor or a broker.** One check inside the accounts service serves every provider;
  a broker or a managed service would add a second store of persons to keep in step with it (quang, 2026-12-11,
  ants-7yv, item 8; quang, 2026-12-16, ants-f5w). A company's own sign-in is an OIDC provider the enterprise
  configures ([Identity](#identity)).
- **Admission by email domain** to a team colony (quang, 2026-12-11, ants-7yv).
- **A personal colony turned into a team colony** (quang, 2026-12-11, ants-7yv).
- **Sharing with colonies off the shared anthub** (quang, 2026-12-11, hub-k53).
