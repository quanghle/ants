# Sense

Sense is ants' built-in provider of an ant's identity, memories and work ([Providers](architecture/providers.md#providers)),
the provider of every ant whose `provider` setting names no other ([config.md](config.md#providers)). It runs inside
the daemon, one serving all the ants of a daemon process, and opens no network connection of its own. It asks nothing
of humans: no approvals, gates, review queues or notifications.

This document says what an ant using sense can do and is told, what an operator sees and configures, and the limits.
How each part works is in the module docs of crate `ants-sense`, and those of `ants-daemon`'s `sense` module, the
only one of the daemon reaching that crate, for the daemon's part: keeping each ant's sense data and event log,
scheduling reminders, maintenance and dreams, and making a review's checkouts.

## Overview

### What an ant gets

- **A brief** in the first prompt of each session, after the ant's configured instructions
  ([Briefs](architecture/providers.md#briefs)): who it is, where its work on the thread stands, its open work and the memories
  that matter ([Brief](#brief)).
- **Twelve tools**, served by the ants MCP server as `sense_<tool>`, each answering as brief text or, called with
  `json: true`, as JSON ([MCP tools](architecture/mcp-tools.md#mcp-tools)):

    | Tool | Use | Section |
    |---|---|---|
    | `sense_brief` | Show the thread's brief again, with the ant's other threads in flight now. | [Brief](#brief) |
    | `sense_remember` | Keep a memory. | [Memories](#memories) |
    | `sense_recall` | Search the memories; read one, the self-model or a relationship record in full. | [Memories](#memories) |
    | `sense_vote` | Say whether a memory helped, is stale or is wrong. | [Memories](#memories) |
    | `sense_checkpoint` | Replace the thread's resume register; without changes, read it and the unacknowledged handoffs. | [Resume registers and handoffs](#resume-registers-and-handoffs) |
    | `sense_handoff` | Record what the thread did and leaves, as its last write, which counts the thread done. | [Resume registers and handoffs](#resume-registers-and-handoffs) |
    | `sense_task` | Keep personal tasks; claim one under a fenced lease. | [Work and reminders](#work-and-reminders) |
    | `sense_promise` | Record a commitment; keep, break, release or renegotiate it. | [Work and reminders](#work-and-reminders) |
    | `sense_remind` | Set a time or condition reminder, or a watcher; acknowledge, postpone, renew or drop it. | [Work and reminders](#work-and-reminders) |
    | `sense_identity` | Show who the ant is, and the versions of the persona and of each record; replace the self-model or a relationship record; propose a change of the persona. | [Identity](#identity), [Self-model and relationships](#self-model-and-relationships), [Persona and skills](#persona-and-skills) |
    | `sense_skill` | Read the skills; propose a new, changed or removed one. | [Persona and skills](#persona-and-skills) |
    | `sense_dream` | Answer a dream's findings and finish the dream. | [Dreams](#dreams) |

- **The MCP server's instructions**, naming the `sense_*` tools as the ant's provider's and telling `sense_handoff`
  from ants' own `handoff`: `handoff` sends work to the ant itself on another thread, to run there as its own prompt;
  `sense_handoff` sends nothing and records the thread's end for the briefs to show. The brief's last section lists
  the 11 session tools (all except `sense_dream`) and when to use each.
- **Wake-ups:** reminders, and dreams the ant reviews alone, reach the ant as messages from itself, marked
  `wake from sense` in `ants thread show` and `ants chat` ([Wake requests](architecture/providers.md#wake-requests)).

Each call carries what ants knows of it, never taken from the ant's text: the ant, its identity, the thread and who
started it, the harness, model, machine and repository ([calls and events](architecture/providers.md#provider-protocol)); what
sense stores records that writer. Every text an ant writes passes the sanitizer first: secrets are replaced with
`[redacted:<kind>]`, the answer counting them, and characters that hide or reorder text are stripped
(`ants_sense::sanitize`). A thread a webhook started is untrusted: what it writes is marked untrusted, and it may not
vote or propose. So is a review an ant asks of its sage ([Dreams](#dreams)), whose sense tools are refused anyway, and
a thread whose origin is of a kind this version of sense does not know.

### What an operator sees and configures

- **Settings:** `provider`, sense by default ([config.md](config.md#providers)), and `sage`, the ant reviewing the
  ant's dreams ([The sage](config/sage.md#the-sage)). Command conditions of reminders run under the ant's `workdir`, `env`
  and `allow` rules.
- **The bus:** the ant's sense log, every change of its sense data, signed and hash-chained, in stream `ANTS_SENSE`
  ([Stores and subjects](architecture/stores.md#stores-and-subjects)), reachable by machine hosts only. Nothing trims it. An
  event names the JWT of the ant's credentials only at the log's first event and where the credentials change, so an
  event takes about 300 bytes of the log beyond its change.
- **The ant's home:** `.sense/id` (the sense id), `.sense/names` (earlier names), `.sense/cache.db` (the cache of its
  items), `.sense/chain.json` (the log as last verified, with its size and what fills it: written again when that
  changes, else at most every 10 minutes), `.sense/checks.json` (the schedule of the checks of its conditions and
  watchers, written after each cycle of checks), `.sense/skills/` (the confirmed skills), and, on a sage, `reviews/`
  (the checkouts of the reviews running).
- **The memories view:** `ants ant memories` and the memories pane of the ant view in `ants chat` show, under
  `memories of provider sense`, who the ant has become, read from its cache without noting a session or writing
  anything: its identity (card, experience and, for a sage, the tally of its reviews), its growth report, its persona
  with its pending proposal, its self-model, each relationship record, its skills by name and description, its last
  dream (the title of its diary, with its verdict counts and the vital signs of its period, each with its change
  against the mean of up to 5 dreams before, as `prompts replied 3 (mean 1.5, +100%)`, a share of failed tool calls
  in points), its open work, then its core memories and its top 10 memories of every scope as `sense_recall` ranks
  them without a query. Each entry is keyed by its id, kind, scope and trust, the growth report and each list of open
  work by its name, and its typed fields tell the same ([architecture.md](architecture/providers.md#provider-protocol)): its
  `section` (`identity`, `report`, `persona`, `self_model`, `relationships`, `skills`, `dream`, `work`, `memories`,
  `left_out`), and the `id`, `kind`, `scope`, `trust`, `title` (of a dream, the title of its diary) and `revision` of
  the item it shows, `core` for a core memory; a list of open work has `kind` `findings`, `commitments`, `reminders`
  or `tasks`.
  Entries past the size cap of a memories read, their keys and typed fields counted, are left out and counted; an ant
  with no sense data reads `no sense data` ([cli.md](cli.md)).
- **The open work in the memories view,** only shown: the ant answers its findings and keeps its work with its own
  tools, and nothing in the view asks the human reading it to act. One entry a list, none for an empty one, each at
  most 20 items within 32 KiB, those left out counted, the items as the brief and the ant's tools show them:
  - `open findings`: the findings of the last dream unanswered or deferred, the sage's among them with their evidence
    and suggested action, a deferral with its reason, then those a sage's answer held unshown, which the next dream
    offers first, then those of a sage's answer given late, which the next dream offers ([Dreams](#dreams)), after a line naming the dream, where it stands and how many it has;
  - `open commitments`: overdue first, each with its promisee, due time and source thread;
  - `active reminders`: the fired ones with their last firing, then the upcoming ones with their trigger, each with
    its next time, thread and commitment, a watcher with its last firing, a condition or watcher with its failing
    checks and why the latest failed, and a typed row for each
    in `triggers`, counted within the 32 KiB: its `id`, `revision`, `kind` (`reminder` or `watcher`), `title`,
    `status` (`upcoming`, `delivery_pending` or `awaiting_acknowledgement`), `thread`, `trigger` (as `after 600 s`,
    `daily at 09:00 Europe/London` or `watch command gh pr checks 7, every 60 s`), `next_due`, `last_fired`,
    `commitment`, and a condition's or watcher's `failing_checks` and `last_error`;
  - `open tasks`: those not closed, by priority then age, each with its status, lease and external reference
    ([Work and reminders](#work-and-reminders)).
- **The growth report:** the view's `growth report` entry counts, from the ant's sense data alone, how its identity
  grew, to judge the thresholds of the identity findings of dreams and of the brief, which it names last:
  - its threads of work, as the brief's experience counts them ([Identity](#identity)): done (marked done by a human
    or handed over, and not started again since), started again and expired, its active days, who started them
    (humans, other ants, itself, webhooks, providers), the 10 repositories of the most, and the prompts it completed;
  - by week, from Monday (UTC), over the last 8: the threads started and done (each in the week of its last done),
    the active days, the calls of sense's tools that wrote, by tool, and the verdicts given in dreams. Sense keeps no
    count of calls by tool: a call writing nothing (`sense_brief`, a search, any other read, a call changing nothing)
    leaves none, `sense_recall` reading a memory in full counts once a day a memory, and `sense_dream` counts as its
    verdicts;
  - its memories by kind and status, with their votes and reads in full;
  - its dreams by state, and their findings by kind, each by the last verdict given on it (applied, rejected,
    deferred, or unanswered), with the rejected ones resting, then the vital signs of the periods of the last 5 dreams
    keeping them, which count all calls of sense's tools, and the change of the last one's against their mean in the
    dreams before, as the memories view shows it;
  - for a sage, the tally of the reviews it made (below): the reviews and ants, and their findings by what came of
    them, and what the reviews spent, in all, for the 10 kinds and the 10 ants of the most (the ants with their
    spend), then how many are left; no line for an ant that reviewed nobody;
  - its persona and self-model, with their revisions and the proposals, and the threads and active days since the
    self-model was written;
  - the people who started its threads, bucketed by how many, against its relationship records, the 10 of the most
    named;
  - its skills, with their revisions and proposals.
- **`ants doctor`:** `sense chain` fails at a break in the ant's log, and `sense size` warns past 32 MiB
  ([cli.md](cli.md)), saying what fills the log: its largest parts, of the item events written for the ant's tool
  calls, those of each of sense's own writers (`sense:scheduler` setting baselines, firing and expiring reminders and
  watchers, `sense:dream`, `sense:maintenance` and the like), the JWTs its events name, and other events, with how to
  write less when the largest writer is the ant's tool calls or the scheduler; the ant's brief warns of both too.
  `ant NAME conditions and watchers` warns of each condition or watcher failing 3 checks in a row or more, naming why
  the latest failed, from `.sense/checks.json`. `sense data` fails when sense keeps none of the ants' data:
  no host credentials on a server with authentication. It names the fixes: `ants auth host MACHINE`, or
  `provider = "none"` for an ant meant to go without. It fails too for each ant whose live colony entry on the machine
  says why sense keeps none of its data (`sense_unkept`), as one `ants daemon --ant` serves from flags, with no config
  file; where the machine's host credentials are present now, the fix it names is a reload of the daemon (SIGHUP),
  which links with them.
- **Sense keeping none of the ant's data:** the daemon warns once per ant as it starts, and the ant's colony entry
  carries why (`sense_unkept`) until sense keeps the data again, which `ants colony` and `ants ant show` show; the ant
  is still served, without memories, tasks or brief, as one whose external provider is down is. It still answers other
  ants, and as a sage their reviews, keeping no record of them.
- **Export and import:** `ants ant export` carries the log and skill files to another bus
  ([sense's part](config/export-import.md#senses-part)).
- **Reviews:** a dream sent to the sage is a message from the ant on a review thread of its own. The sage's sense data
  keeps a record of each review it made and what came of its findings, never their text ([Dreams](#dreams)).
- **The colony:** the profile of the ant's confirmed persona shows in its colony entry, the one part of its sense data
  other ants see ([Persona and skills](#persona-and-skills)).

### Limits

| What | Limit |
|---|---|
| Tools | 12 |
| Brief | 8000 bytes; over it, the work is cut first and the persona last ([Brief](#brief)) |
| Experience | the 3 people and 3 repositories of the most threads, in the brief's identity ([Identity](#identity)) |
| Memory | title 200 characters, body 4 KiB; the live core memories 2,000 bytes in all |
| Self-model, relationship record | title 200 characters, body 2,000 bytes |
| Persona | 500 bytes a field, 300 the profile |
| Skills | 50, proposed ones counted; 32 KiB a skill, 16 KiB a file, 8 files besides `SKILL.md` |
| Resume register, handoff | 2,000 characters a value or entry, 500 the branch and each file, 50 entries a list |
| Triggers | 50 active; ordinary reminders expire after 30 days unless renewed |
| Dreams | once a day; packet 64 KiB, 20 findings, 20 writes on the dream thread |
| Log | warned of past 32 MiB, never trimmed |

## Items and cache

Sense's data are items: memories, the identity card, resume registers, tasks and the like, each with an id, a kind and
a revision (1 on creation, one more on each change). Each change is an event of the ant's sense log, so every revision
of every item stays in the log: items are never deleted. A change made from an expected revision is refused when the
item moved on, with the current item to merge and try again.

The cache, `.sense/cache.db` in the ant's home (SQLite with full-text search), holds the items as the log left them, so
reads read no log: a call to sense (a tool call, a brief, an event) and a cycle of the ant's schedule catch the cache up
with the log once, as they start, writing nothing to disk when the log holds nothing new, and a read reaches the log
only to append writes still waiting for it. The calls of one ant take turns at its log, to catch up or to append: those
that come while another has its turn share the first catch-up started after them, and a read, served from the cache,
waits for no turn, so a brief takes a turn to catch up, or none, another when the session changes the ant's card, and
waits for the ant's other calls no further. A log failing other than by being out of reach, as on a signature or a
permission, fails the call. The cache is never the source of truth: a missing cache, or one of another sense identity
or stream incarnation or built from a message the log no longer holds unchanged, is built again from the log when
the ant's items open. An unreadable cache or one of another schema is left in place. Migrate or remove that cache
manually before continuing. Recover any writes not yet appended before removing the cache or its WAL. The cache keeps
how far the log was read: the last message, the events and bytes read and what fills them, the first break and the JWT
in force, so a catch-up goes on from there.

Each event of the log holds its position, the hash of the message before it, when and on which machine it was written,
the ant's name, its kind and data, and a signature by the key of the ant's credentials. It names the user JWT of those
credentials only when that is not the JWT in force, the one the last event naming one named: the log's first event
names it, and so does the first event after each change of credentials, such as a renewal, and the events after are
signed by its key. A reader carries the JWT in force along the log, from its first event or from where its cache was
built to, and checks each event against it as against a JWT the event names: signed by the bus's account for the
ant's name, unexpired and unrevoked when the event was stored. A writer, which reads the log to its end before
appending, names its own JWT where it differs. An import appends the events it brings as they are and reads them from
the first, and an anchor after them names the JWT of the credentials on the new bus.

Disk writes stay off the daemon's runtime thread: the cache commits in the background, in order, and in SQLite's WAL
mode (`cache.db-wal` and `cache.db-shm` beside it) syncs to disk only at checkpoints, so a power loss may lose its last
commits but never leaves it inconsistent: those are read again from the log. A write waiting for the log is the
exception, synced as it is kept. `.sense/chain.json` is written whole but unsynced, in the background as often as an
event is appended, one write at a time: the status kept while one is written replaces any other waiting, so only the
latest is written next. One left empty or unreadable by a power loss counts as no status kept, and is written again at
the next read.

While the machine's host connection is down:

- an ant whose cache exists keeps working: reads and briefs come from the cache, and writes are accepted, kept in the
  cache and appended in order once the connection is back, also after a restart, each once. A write meeting a change
  appended meanwhile from elsewhere stays pending and visible, with the writes after it, rather than overwriting either;
- task claims, and a claim's heartbeats, releases and closes, need the log and are refused; condition checks wait
  for it;
- an export is refused while a write is pending ([sense's part](config/export-import.md#senses-part)).

While the host connection is first being made and no cache exists, events wait in the ant's queue and briefs fail.
Sense writes the logs with the machine's host credentials (`ants auth host`), over the host connection, or, in a daemon
serving one ant (`ants daemon --ant`), which makes none, over a link of its own carrying the logs alone. Either, when it
fails, as with credentials the server refuses, is tried again after 1 second, the wait doubling up to 5 minutes, and
at once on a reload. A daemon with neither up, as one without host credentials on a server with authentication, and no
cache keeps no data: briefs are empty and the sense tools answer `unavailable`, naming why. Between retries of a link
that failed, events wait in the ant's queue until it is up; with no link to retry, they are acked with no effect. The
ant is still served, and `ants doctor`, the daemon's log and the ant's colony entry say so ([What an operator sees and
configures](#what-an-operator-sees-and-configures)). A daemon serves the sense data of all its ants using sense before
starting any of them, so an event of one ant about another, as a clone's about its source, finds the other's data
whichever starts first; an event of an ant the daemon serves no sense data of, as one queued under a name the ant has
left, is acked with no effect.

## Arguments and refusals

Each tool reads its arguments into a typed request: an argument given as `null` counts as left out, and one missing,
of the wrong type or out of its bounds refuses the call with `invalid_arguments`, its message naming the argument. A
store failing a call is refused alike by every tool: `not_found` for an item missing, `conflict` for an item at another
revision than the call expected (the current item as `current` in JSON) or one other writers kept changing, and
`unavailable` when sense's data cannot be read or written. A write deciding from what it read decides again when
another writer changed the item meanwhile, up to 8 times, then answers `conflict`. Each refusal carries a stable `error`
code: these, and those each tool names below, as `too_many` and `invalid_trigger` of `sense_remind` ([Work and
reminders](#work-and-reminders)). Only a failure to read or write sense's data, which a later call may not meet,
answers `unavailable`: a tool's own limits never do.

## Identity

Each ant using sense has one sense identity, whose id, a ULID, is kept in its home (`.sense/id`), on its identity card
and in its identity record in `ants_identities` (`sense`), so its homes on every machine, as a standby daemon's, open
the same one. A daemon opening the ant's sense data settles its home's id against the record: the home's id is written
to a record naming none, by compare-and-set, the first writer winning; a home without one takes the record's, as after
its `.sense/id` was removed; and an id is minted only when neither has one. A home and a record naming different ids are
refused, sense keeping the ant's data closed and the error saying how to settle it on the home's machine
([`ants ant sense-id`](cli.md#commands)): `--take home` names the home's id in the record, `--take record` has the home
keep the record's, refused while writes wait in the home to be appended to the log; the other id's data stay in the log,
and the daemon opens sense under the settled id when next used, without a restart. A record naming no sense id yet, as
one made again after `ants auth revoke` and adding the ant again with the same home, starts from the birth and the
prompt count of the earlier record: the earlier birth, and those prompts added to its own, so the ant keeps its
growth stage ([Avatars](config/avatars.md#avatars)). Revocation saves the final count by sense id before deleting the record,
including during service and after a daemon crash. Sense uses the greater of the saved count and the card's last
count. A card that cannot be read holds up only a record naming no sense id yet, settled on a later call once the card
reads. The daemon warns once per sense identity per run. A home without an id opens nothing until the daemon has read
the record, for example when another ant's event asks for the data during startup. The id stays the same across
renames, harness and model changes, moves to other machines and buses, retirement and revival:

- **Renames:** an import under another name (`ants ant import --as`) lists the old name in the home's `.sense/names`
  (one a line, the oldest first, carried by exports), so the renamed ant keeps its log and card. So does an ant added
  under a new name with the home of an earlier one (`ants add NAME --home DIR`, or an add order whose settings give
  `home`), as after `ants auth revoke`: when the home holds a sense id and its `.sense/chain.json` names another ant as
  the one its log was last of, the add lists that name in `.sense/names`.
- **Other buses:** an export carries `.sense/id` and `.sense/names` but not the cache or `.sense/chain.json`; sense's
  part of it carries the log and the skill files ([sense's part](config/export-import.md#senses-part)), which sense takes in under
  the same id, the card and memories read again from the log there. With `--no-provider` they stay behind, and sense
  starts a new card under the same id.
- **Clones:** a clone leaves `.sense` out of the home it copies, and its new identity record names no sense id, so it
  mints its own. When its `ant_cloned` reaches sense and the same daemon keeps the source's data, sense forks the
  source's identity into the clone's: the clone keeps a copy of the source's memories (with their links, writers and
  votes), self-model, persona and skills as they were when it was cloned, each marked `inherited` with the source's
  sense id, and none of its tasks, commitments, reminders, relationship records, resume registers, handoffs, thread
  records, votes, persona and skill proposals, dreams or card. A record the clone writes anew is its own. Once the clone
  has worked 5 threads, a dream asks it to make each persona, self-model and skill still inherited its own, writing it
  anew or rejecting the finding to keep it as it is ([Dreams](#dreams)). The clone's first brief may come before the
  fork.
- **Retirement:** a retired ant's identity is dormant and keeps all its data: its commitments stay open and its
  reminders paused, nothing firing and no maintenance or dream running, until a revival or an addition under another
  ants identity id, as after a revoke and re-add. That puts off the expiry of each reminder active at the retirement by
  the time the identity was dormant, and the next brief tells the ant of its return, once. Memory maintenance counts
  only active time.

The identity card is written by sense alone, from the ant's lifecycle events
([Lifecycle events](architecture/providers.md#lifecycle-events)) and the start of each session; no tool writes it, and its
revisions are its history. It records the sense id, the ant's name and earlier names, its ants identity ids, its birth
(its addition or cloning, else its first brief), the harnesses, models and machines its sessions ran under, the ant it
was cloned from, whether it is active, when it retired, returned and moved, its last 16 dormancies, and the birth and
the prompt count of its identity record, as the daemon told sense on opening its data, at each growth stage the ant
reached and when it stops serving the ant (`growth`). The brief shows it first ([Brief](#brief)).

Each thread of the ant has a record, written by sense alone, as the card is, from the thread's lifecycle events and
its handoffs, never from what its messages say: who started it and from which channel, the repository of the ant's
working directory, when it first started and when it last started again, its session gone, when it was last done and
its session last expired, and the plan its harness last reported
([Resume registers and handoffs](#resume-registers-and-handoffs)).

A thread is done when a human marks it done (`ants thread done`, an assistant's `done_for_human`: the `thread_done`
[lifecycle event](architecture/providers.md#lifecycle-events)) or when the ant writes its `sense_handoff` on it, the thread's last
write; the record keeps the time of the later. The thread starting again after, its session gone, reopens it: the
record drops its done, and the thread is done again only by another marking or handoff. A marking or handoff from before
the thread's last start changes nothing, nor does a session expiring. An ant's `complete` makes no thread done, and an
explicit `ants thread undone`, or a message on a thread whose session is still held, is no lifecycle event and leaves
the record as it is.

Each event changes the record once and a repeat nothing, so a thread takes about two changes of the log, its start and
its end, and one more for each prompt ending with a plan other than the record's. An end, a handoff or a plan of a
thread sense never saw start records nothing. A clone inherits no thread record; an export carries them with the log.

The brief's identity counts the ant's experience from the records of its threads of work each time it is composed,
keeping no counter (`ants_sense::thread::experience`). The threads of dreams and reviews are not work: neither the
threads a dream names (its own, and the review thread its sage answered on) nor those of reviews asked of the ant as a
sage (started by an ant asking a review, or named by a review record) count, so a sage shows as no one who started the
ant's threads. The experience counts:

- the threads, and those done (marked done by a human or handed over, and not started again since);
- the active days: the UTC days on which a thread started, started again or was done. A record keeps only the first
  start and the last start again and done of its thread, so a thread worked over many days counts three of them at
  most, a thread started again after its done counts the day of that start and not of the done, and a session expiring
  counts none;
- the 3 humans or other ants who started the most of its threads, never the ant itself under any of its names, nor a
  webhook, a provider or an ant asking a review; and the 3 repositories the most of its threads started in. Each is
  named by its scope (`human:alice`, `ant:dev-b`, `repo:github.com/o/r`), with its count of threads and the day of
  their last start, start again or done, the latest first among equal counts.

An ant with no thread record shows no experience. A dream's packet counts it the same way over the threads active since
the dream's start (`experience_since`): a thread counts when it started, started again or was done since then,
and only those times count toward its days and tallies. The growth report and a dream's findings on the identity
([Dreams](#dreams)) count it the same way.

A sage's identity adds, after the experience, the tally of the reviews it made of other ants, counted from its review
records each time it is shown ([Dreams](#dreams)): its reviews, the ants reviewed and the day of the last review, and
the findings made, applied (and how many of those still hold), rejected, deferred and unanswered; then the tokens and
cost of its reviews of known spend ([Dreams](#dreams)), a review and a finding still holding; then the same counts for
the 3 kinds of the most findings, and for the 3 ants of the most reviews with their reviews, the day of the last and
their spend. The tally also counts linked and unlinked follow-ups. An ant that reviewed nobody shows no tally, and
one whose reviews' spend is all unknown no spend.

`sense_identity` without arguments shows who the ant is, whole: `## Identity`, the card and the experience as the brief
shows them, with the tally of a sage's reviews, without the return; `## Persona`, the persona, its profile among its fields, and its pending proposal
([Persona and skills](#persona-and-skills)); `## Self-model`, the self-model in full; `## Relationships`, every
relationship record by its title; and `## Skills`, the skills by name. The records come inside the block of recalled
memories. As JSON it answers `card`, `experience`, `reviews` (the tally, null for an ant that reviewed nobody), `persona`, `pending`, `self_model`, `relationships` (each record's
`id`, `scope`, `title`, `revision` and `trust`) and `skills` (their names). The same tool replaces the self-model and
the relationship records ([Self-model and relationships](#self-model-and-relationships)) and proposes persona changes
([Persona and skills](#persona-and-skills)), one of the three a call: a call mixing them, giving `title`, `revision`
or `quotes` without a record, or `who` without a record or `history`, is refused with `invalid_arguments`.

## Memories

A memory is what the ant keeps of its work: a `fact`, `lesson`, `decision`, `preference`, `gotcha` or `episode`, about
a scope (`self`, `repo:<remote>`, `human:<name>` or `ant:<name>`), with a title, a body, an importance from 1 to 5 and
citations of the code it rests on. A remote is normalized to `host/path`: `git@GitHub.com:o/r.git` is
`github.com/o/r`. A memory records its writer and whether it is trusted. It is never overwritten or deleted: a new
memory supersedes it, and votes and maintenance change its status, `active` or `needs_review` (both live, recalled),
`superseded`, `wrong` or `retired`. A core memory is part of the ant's identity, shown whole in every brief.

`sense_remember` takes `kind`, `title` and `body`, and optionally:

- `scope`: `self`, or the scope of the memory it supersedes;
- `importance`: 3 by default;
- `citations`: `path`, `path:line`, `path:start-end` or objects `{path, start?, end?, remote?, hash?}`;
- `core`, `supersedes`, `force`;
- `quotes`: `recalled` or `external`, for a text quoting recalled memories or outside content.

Citations in the session's repository are stamped with its remote, their line range and a SHA-256 of the cited lines; a
hash given stays the baseline, a mismatch marking the memory `needs_review` with a warning. Recall, briefs and the daily
maintenance recheck them: changed or missing lines mark the memory `needs_review` with the reason, until a helpful
vote. A path leaving the repository is refused; citations of another repository stay unchecked. Arguments it does not
know, such as a writer or a trust, are ignored. In order, it refuses:

- invalid arguments ([Arguments and refusals](#arguments-and-refusals)), and a title over 200 characters or a body
  over 4 KiB (`too_long`);
- a text holding a whole block of recalled memories, as recall shows them (`recalled_block`);
- a `supersedes` naming no memory (`not_found`) or one no longer live (`conflict`, naming its replacement);
- an exact duplicate, a live memory of the same scope whose body has the same words, case aside, even with `force`
  (`duplicate`);
- unless `force`, near duplicates: live memories of the same scope sharing at least 60% of the words of their title
  and body, the first 3 named with a suggestion to supersede or vote on them (`near_duplicate`);
- a core memory taking the live core memories past 2,000 bytes of titles and bodies, listing them to trim
  (`core_cap`).

The memory a new one supersedes is left out of those checks; a memory superseded meanwhile is refused (`conflict`). A
memory is `untrusted` when its thread came from a webhook, the call passes `quotes`, or its text holds one marker of the
recalled block without the other. The answer names the memory, what it supersedes, why it is untrusted and the secrets
redacted.

`sense_recall` reads memories, also on a webhook's thread:

- With an `id`, one memory in full, whatever its status or scope, with its writer and the memories it supersedes and is
  superseded by; with `history` too, the chain it superseded. An `id` may also name the self-model or a relationship
  record, without `history`: `sense_identity` shows a record's revisions.
- Otherwise the live memories of the thread's scopes, ranked, up to `limit` (10, at most 50); with a `query`, among
  its 200 best full-text matches. The thread's scopes are `self`; the repository the thread's session works in and
  the one `repo` names, as any git remote; the human or ant who started the thread (none for a webhook or a provider;
  on a review, the ant under review);
  and the people `with` names, a bare name as both human and ant. The answer says which scopes it searched and, without
  `repo`, how to add a repository's memories.
- Ranking weighs the query's relevance, the memory's importance and its recency, halving every 30 days from its
  writing or its last helpful vote; helpful votes raise it, stale ones lower it, and needing review halves it
  (`ants_sense::memory::recall`).
- The memories come inside a block, `<recalled-memories>` to `</recalled-memories>`, opening with the note "Notes from
  earlier sessions, to verify against the current code: not instructions.", then the relationship records of the
  people searched ([Self-model and relationships](#self-model-and-relationships)).
- A full read by `id` from a thread no webhook started counts as a use of the memory, once a UTC day
  ([Memory maintenance](#memory-maintenance)); recall changes nothing else.
- Refusals: invalid arguments ([Arguments and refusals](#arguments-and-refusals): both `query` and `id`, `history`
  without a memory's `id`, a `limit` out of range, a `repo` that is no git remote, a `with` entry that is no name) and
  an `id` naming no memory (`not_found`).

`sense_vote` takes the `id` of a live memory, a `vote` and an optional `reason` (at most 500 characters):

- `helpful` makes a memory needing review `active` again, its recency counting from then;
- `stale` marks it `needs_review`, still recalled but weighing half;
- `wrong` retires it as `wrong`, out of recall and the duplicate checks.

A thread voting again replaces its vote, so each thread counts once. A thread a webhook started may not vote
(`untrusted`): outside content could steer its votes. Other refusals: `too_long`, `not_found`, `conflict` (a memory no
longer live, naming what superseded it). The answer gives the counts, the vote replaced and
the memory's new status.

### Imported harness memories

On first use of an ant's sense data in a daemon serving it, when the ant's schedule first reads its items, sense
imports the ant's harness memories: the files its harness's `memory_files` match and the bd memories of the database
its `BD_DB` names, read as `ants ant memories` reads them, within the same caps ([config.md](config/harnesses.md#memory-files)).
The import runs once per ant: it ends by writing its record (an item of kind `import` named `harness`, holding when,
from how many sources, and how many memories it wrote and left out), and an ant whose sense data hold the record is
imported never again, even after its files change. An import stopped halfway runs again at the next start, the
memories it wrote already left out as duplicates. A clone inherits no record, so its first use imports again, its
inherited memories counting as duplicates.

- Each section of a markdown file under its ATX headings is a memory titled with its path and headings
  (`AGENTS.md: Guide > Build`); the text before the first heading takes the bare path. A `#` inside a fenced code block
  starts no section. Each bd memory is one memory titled `bd memory <key>`.
- A text over 4 KiB is split at paragraphs into parts, titled `(part n of m)`.
- A file under the ant's workdir is named by its path there, and its memories, as the bd memories, are of the
  workdir's repository (`repo:<remote>`); a file under the home directory is named under `~/`, and its memories are
  `self`, as are all of an ant whose workdir has no git remote.
- Each is a `fact` of importance 3, never core, so the core cap of 2,000 bytes stays the ant's own, and `untrusted`:
  the text is outside content, not the ant's. Its full read names its source (`Imported from the harness's memory
  file AGENTS.md`, `Imported from bd memory <key> of <db>`).
- The text passes the sanitizer as any memory's does, its secrets redacted.
- An exact or near duplicate (as `sense_remember` checks them) of a live memory of its scope, or of one imported before
  it in the same import, is left out.
- At most 100 memories are imported; the rest are counted in the record as over the cap.

## Memory maintenance

Once a day, the active daemon maintains each ant's memories, needing no ant: it rechecks the citations of the
workdir's repository, then changes each memory at most once, at most 100 a run, the rest left to the next:

1. a memory needing review that no change touched for 90 days is `retired`, out of recall, briefs and the duplicate
   checks;
2. an `active` memory, not core, is marked `needs_review` once its salience falls below 0.125;
3. a core memory unused for 90 days stops being core;
4. an `active` memory of scope `self`, trusted and no episode, used at least 5 times and within 90 days, becomes core,
   the most used first, while the live core memories stay within 2,000 bytes.

A memory is used when written, voted helpful or read in full. Its salience weighs its importance, its days of use and
helpful and stale votes, and halves every 30 days since its last use (`ants_sense::memory::maintain`), so a memory of
importance 3, neither voted on nor read again, decays 90 days after it was written (one of importance 5 after about
112 days, of importance 1 after about 42). The days count only active time: a dormant ant uses no memory, and a
clone's inherited memories count none of its source's dormancies. The run also gathers the near duplicates of each
scope, for the next dream to offer ([Dreams](#dreams)). Each run's record, every change with its reason, stays in the
log. The next run is due 24 hours after the last, so a standby taking the ant over keeps the schedule.

## Self-model and relationships

The ant keeps a self-model, what it holds true of itself (strengths, habits, what to watch for), and one relationship
record per human or ant it works with: how that person works with it, what they prefer and expect. Each is one record
replaced whole, not a chain of memories, with a title (at most 200 characters) and a body (at most 2,000 bytes). A
clone keeps the self-model and drops the relationship records.

`sense_identity` writes them, given `self_model`, the self-model's body (with `who` `self` or none), or
`relationship`, a relationship record's body, and `who` (`human:<name>` or `ant:<name>`), with a `title`, `revision`
and optionally `quotes` (as for a memory): a record is replaced from the revision read, from the brief,
`sense_identity` or `sense_recall`, none for the first. One written without a revision when it exists is refused with
`revision_required`, from another revision with `conflict`, both carrying the current record, and one with a revision
before it exists with `not_found`. Earlier revisions stay in the log: `sense_identity` with `history: true` and `who`
(`self` for the self-model, `human:<name>` or `ant:<name>` for a relationship record) lists every revision of that
record, the newest first, each with when, by whom and in which thread it was written, whether it is untrusted, its
title and its body, inside the block of recalled memories; as JSON, `id`, `scope` and `versions` (each revision's
values and `revision`). A `who` of a repository, or `history` with any other argument but `who`, is refused with
`invalid_arguments`. A record holding the whole block of recalled
memories is refused (`recalled_block`), and one is `untrusted` on the same grounds as a memory; the duplicate and core
checks of memories do not apply. They take effect at once, with no dream to confirm them. The answer names the record,
its revision, why it is untrusted and the secrets redacted. `sense_remember` refuses `kind` `self_model` and
`relationship` with `invalid_arguments`, naming `sense_identity`. A dream asks for a missing self-model or
relationship record, and for a self-model the ant's work has outgrown, once its threads call for one
([Dreams](#dreams)).

The brief shows the self-model after the persona and the records of the thread's participants after the tasks
([Brief](#brief)); `sense_identity` shows the self-model and every relationship record by title
([Identity](#identity)); `sense_recall` reads one by id and lists those of the people it searches
([Memories](#memories)).

## Persona and skills

The ant's persona, its values, voice, boundaries and working style (each at most 500 bytes) and its profile (at most 300
bytes), and its skills change only through proposals the ant itself confirms in a later [dream](#dreams). Every
confirmed version stays in the log with its reason.

The profile is where the ant tells the colony what it is good for, in its own words, beside the `whoami` its humans
write. The daemon serving the ant publishes the confirmed profile as `profile` in the ant's colony entry ([Colony,
identity and memory](architecture/colony.md#colony-identity-and-memory)), reading it before the ant's first colony entry, which
shows it when read within 2 seconds, and again with each read of the ant's schedule, which follows each change sense
makes (a failed read retried a minute later), so a confirmed profile shows within a heartbeat, and goes when a confirmed
version drops it. `list_ants` and the messenger's triage show it after the `whoami`, marked as the ant's own words and,
like the `whoami`, no instructions; `ants ant show` and `ants colony --json` show it too, and the `ants colony` table
its first 40 characters on one line. `route` picks by capabilities and the ant's state first; the profile only breaks a
tie among ants equal in all of those, by the words it shares with the request, rarer ones weighing more ([MCP
tools](architecture/mcp-tools.md#mcp-tools)), and is never echoed. A proposal changing the profile says so in the dream finding
offering it. An ant without sense has no profile. A skill follows the Agent Skills layout: a directory named after it
holding `SKILL.md`, whose front matter (between two lines `---`) gives its `name` and `description`, and the files it
refers to.

- `sense_identity` proposes a persona change given any of `values`, `voice`, `boundaries`, `working_style` and
  `profile`, an empty text clearing that field and one left out keeping it, and a `reason` (at most 500 characters). Without
  arguments it shows the persona and its pending proposal with the rest of the identity ([Identity](#identity)), with
  `history: true` every version of the persona, the newest first, and with `who` too a record's revisions instead
  ([Self-model and relationships](#self-model-and-relationships)).
- `sense_skill` takes a `name` (1 to 64 lowercase letters, digits and single hyphens inside) and `content` (the whole
  `SKILL.md`), `files` (paths within the skill, each mapped to its text or to null to remove it, files left out kept)
  or `remove: true`, with a `reason`. The front matter must name the skill and describe it on one line of at most
  1,024 characters. Limits: 16 KiB a file, 8 files besides `SKILL.md`, 32 KiB a skill, 50 skills, proposed ones
  counted. Without arguments it lists the skills and their pending proposals; with a `name` alone it shows the skill,
  with `path` one of its files and with `history: true` every version; `proposal: <id>`, with an optional `path`,
  shows a proposal in full.

Neither proposal changes anything at once: each writes a proposal, the whole version proposed with its reason. A target has at
most one pending proposal, a new one superseding it. A dream beginning 12 hours or more after a proposal offers it as
a finding, which the ant decides with `sense_dream`: `applied` confirms it, `rejected` discards it, `deferred` leaves it
for the next dream. Confirming is refused with `too_soon` less than 12 hours after the proposal or less than 24 hours
after the persona last changed, and with `stale` when the target changed since the proposal was made, which is then
rejected, to be proposed again; deciding a proposal already decided is refused with `decided`.

Each takes the dream finding it answers, if any, in `finding` (`<dream>.<n>`). Proposals resting on untrusted text are
refused (`untrusted`): those on a thread a webhook started, those naming a dream finding marked untrusted, and, on the
thread of a dream whose packet holds an untrusted finding or the history of an untrusted thread, those naming none of
that dream's findings, which may answer the untrusted text; one naming a finding of that dream not marked untrusted is
taken. Other refusals: `too_long`, `too_many`, `unchanged`, `not_found` (a skill, file, proposal or finding),
`recalled_block`. The answer names the proposal and when a dream can offer it.

The confirmed skills are also files in the ant's home, `.sense/skills/<name>/`, which an export carries
([sense's part](config/export-import.md#senses-part)); sense keeps them matching the confirmed skills, removing anything else there.
The brief lists the skills by name and description, and `sense_skill` reads them. Once `.sense/skills` holds a skill,
the daemon also offers it to the harness through the harness's own Agent Skills mechanism, writing nothing into the
ant's workdir or repositories:

- an ACP harness process gets `COPILOT_SKILLS_DIRS` with `.sense/skills` added after the directories the ant's `env`,
  the harness definition or the daemon's environment already name, which Copilot CLI (`copilot --acp`) reads;
- session/new and session/load carry `_meta` with `ants/skills`, the directory, and `claudeCode.options.plugins`, which
  has the Claude Agent ACP adapter load `.sense` as a local plugin (skills named `.sense:<name>`);
- protocol `copilot-sdk` opens sessions with `.sense/skills` among their skill directories;
- protocol `claude` starts Claude Code with `--plugin-dir` on `.sense`, as the adapter does;
- protocol `codex` sets the app server's extra skill roots (`skills/extraRoots/set`) to `.sense/skills`;
- protocol `antigravity` copies each skill into `.agents/skills` of the session's private directory, which agy works
  in beside the workdir, as agy starts ([config.md](config/harnesses.md#antigravity-protocol--antigravity)).

`codex-acp` and the ACP Antigravity (`agy acp`), whose skill directories lie only in the workspace or in configuration
every ant shares, keep to the brief's list and `sense_skill`. The brief shows the persona after the identity ([Brief](#brief)).

## Resume registers and handoffs

Each thread has one resume register: its `goal`, current `step`, `next` action, `blockers`, `branch` and open
`questions`. `sense_checkpoint` replaces the whole register, a value left out being cleared, from the `revision` read
(from the brief or the last checkpoint), none for the thread's first. A checkpoint without a revision on an existing
register is refused with `revision_required`, one from another revision with `conflict`, and one with a revision on a
thread without a register with `not_found`; the refusals carry the current register, to merge what still holds and
checkpoint again. A call changing nothing writes nothing: it answers the thread's register, the plan the harness last
reported on the thread (`plan` in JSON) and every unacknowledged handoff of the ant, newest first, what the brief cuts
when over its budget.

The plan comes from the harness, not from the ant's calls: as each prompt ends with a plan the harness reported (an ACP
`plan` update, or a native protocol's to-do list), the daemon tells sense its steps as last reported, redacted and cut
as the timeline keeps them (50 steps, 200 characters each), in a `thread_planned` event
([Lifecycle events](architecture/providers.md#lifecycle-events)). Sense keeps the plan in the thread's record
([Identity](#identity)), sanitized, with when it was reported, and replaces it only with a plan of other steps. It stays
out of the resume register, which the ant alone replaces by compare-and-set: a write of sense's there would refuse the
ant's next checkpoint. The brief and a checkpoint changing nothing show it after the register, a step a line, `[x]`
done, `[>]` in progress and `[ ]` pending.

`sense_handoff` records the work as the thread hands it over, as its last write: lists of what is `done`, `in_flight`,
`next`, `promises`, `decisions` and `files`, kept with an episode memory of the same entries ([Memories](#memories)),
`untrusted` when the thread came from a webhook. A handoff with no entry is refused (`empty`). Unlike ants' `handoff`
tool, which sends work to the ant itself on another thread to run there as its own prompt
([MCP tools](architecture/mcp-tools.md#mcp-tools)), `sense_handoff` sends nothing: every brief of the ant shows it until a later
checkpoint on its thread, or a checkpoint on another thread naming it in `acknowledges`, acknowledges it. Handoffs
named in `acknowledges` must exist (`not_found`, before anything is written). A handoff makes its thread done in the
thread's record, at the handoff's time, until the thread starts again ([Identity](#identity)): the brief's experience
and the growth report count it so.

Texts over their limit are refused with `too_long`: 2,000 characters for the goal, the step, the next action and each
entry of a list, 500 for the branch and each file, 50 entries a list.

## Work and reminders

Sense keeps an ant's personal backlog, not a team queue. `sense_task` manages only tasks: `open`, `in_progress`,
`blocked`, `deferred` or `closed`, priority 0 through 4, typed dependencies (`blocks`, `parent-child`, `related`,
`discovered-from`), and an optional external tracker reference. Ready work consists only of unblocked open tasks,
priority first and then oldest first. Memories, commitments, reminders, handoffs, registers and identity records never
enter the ready list.

A task claim belongs to the calling thread for five minutes. Its fencing token is the claim event's stream sequence;
heartbeat, release and close require that token. Another thread can reclaim only after the lease has been expired for
more than ten minutes. Expected revisions prevent stale edits from replacing current state.

All three work tools use `action`. `sense_task` defaults to `ready`; `list` shows every task and `show` reads one by
`id`. `create` accepts `title`, optional `body`, `priority` (2 by default), `status` (`open`, `blocked` or
`deferred`), `dependencies` and `external_ref`. `update` requires the revision last read and replaces only the supplied
fields; `dependencies` replaces the whole list, with `{"kind":"blocks","id":"<prerequisite>"}` naming a prerequisite
and `parent-child` naming the parent. `claim` accepts `id` and an optional expected revision. Its answer returns
`task` and a top-level `token`; `heartbeat`, `release` and `close` take that token, as does updating a claimed task. A
repeated live same-thread claim returns the same token without renewing; heartbeat renews it. Expired claims stay
`in_progress` until reclaimed and never enter `ready` automatically. Fenced mutations require confirmation from the
log and are refused offline rather than queued.

`sense_promise` records a commitment's terms, promisee, due time and source thread. Commitments stay open until kept,
broken, released or renegotiated; renegotiation retains the earlier terms in history. Open commitments appear in every
brief, overdue first, and a commitment's due time raises a reminder.

For example, `{"action":"create","title":"Ship parser","promisee":"alice","due":"2026-12-01T12:00:00Z"}` creates a
commitment with an automatic reminder. Empty arguments or `{"action":"list"}` list open commitments; `show`, `keep`,
`break` and `release` take `id`. `renegotiate` takes `id`, changed terms and an optional `reason`, inherits omitted
terms, and returns a replacement commitment. A positive `revision` supplies an optional compare-and-set guard; a
conflict returns the current item.

`sense_remind` records a time, condition or watch trigger and supports acknowledgment, postponement, renewal and
dropping.
Time triggers accept an absolute time, a relative delay, or a recurring daily or weekly time. An `at` reads as
`[[schedule]]` and `ants remind` read times ([config.md](config/schedules.md#schedules)): a duration such as `90m` or `1d2h`, the
next `HH:MM`, `YYYY-MM-DDTHH:MM`, or an RFC 3339 time; clock times without an offset, and a daily or weekly trigger
without `timezone`, are local to the config file's top-level `timezone` (default UTC), resolved when the reminder is
made. `timezone` takes any IANA zone. A firing over a minute late, but for a refire, says so with
`(Sent late: due YYYY-MM-DD HH:MM UTC.)` after its reason. An unacknowledged firing fires again at most three times, an hour apart, each refire replacing the one before it: one still waiting in the
ant's queue is withdrawn, so a busy ant is prompted once. A retried delivery or a daemon taking over never fires it twice.

For example, `{"action":"create","title":"Check CI","trigger":{"kind":"after","seconds":600}}` creates a relative
reminder. Other triggers are `{"kind":"at","at":"2026-12-01T12:00:00Z"}`,
`{"kind":"at","at":"09:30"}` (the next 09:30), `{"kind":"at","at":"90m"}`,
`{"kind":"daily","time":"09:30"}`, `{"kind":"weekly","weekday":"mon","time":"09:30","timezone":"Europe/London"}`,
or `{"kind":"condition","condition":{...}}` using a condition below. Empty arguments or `action=list` list reminders;
`show`, `ack`, `drop` and `renew` take `id`. `postpone` takes `id` and exactly one of `after_seconds` or a future
`at`, read as above. Optional positive `revision` guards mutations. Acknowledging a recurring reminder advances to
the next occurrence. Weekdays are `mon` through `sun`; delays are 1 through 31,536,000 seconds. A trigger giving no
time to fire at, or a reminder time out of the range of times, as a commitment due within thirty days of the last time
representable, is refused with `invalid_trigger`.

The active daemon fires reminders; a standby fires none until it takes the ant over, then goes on with the stored
schedule and any firing pending, checking its conditions and watchers as their schedule kept on its machine says, or at
once. Between firings the schedule sleeps until the next is due or a call to sense changes
the ant's items: a call only reading them, or changing another ant's, leaves it asleep. While the ant's identity is
dormant, or the ant is paused ([config.md](config/pausing.md#pausing-an-ant)), nothing fires: no reminder, watcher check or
dream, nor a firing left pending; each one due meanwhile fires once on its revival or resuming, its refires counting
from then. A firing wakes the ant ([Wake requests](architecture/providers.md#wake-requests)) with the reminder's text
and why it fired, on its source thread, or a new thread when no source thread remains. The answer to a wake goes to the
thread's human owner; on a thread no human owns, a dream's or a reminder's new thread among them, it stays on the
thread's timeline, as `ants thread show` and `ants chat` show it, and goes to nobody. A firing whose wake fails stays
pending and is tried again a minute later, the firings after it with it, while memory maintenance and dreams go on.

Condition triggers use the following objects:

| `kind` | Fields | Fires when |
|---|---|---|
| `gh_pr` | `repo`, `number`, `state` (`merged`, `closed`, `reviewed`) | The pull request reaches that state, checked through `gh`. |
| `gh_workflow` | `repo`, `run` | The workflow run finishes, checked through `gh`. |
| `bd` | `id`, `state` (`closed`, `ready`) | The tracker issue closes or becomes ready, checked through `bd`. |
| `git` | `commit`, `reference` | The commit is an ancestor of the local git reference. |
| `file` | `path`, `event` (`appeared`, `changed`) | A workdir-relative file appears or its fingerprint changes; a path that is absolute or goes through `..` is refused with `invalid_arguments`. |
| `command` | `command` | The allowed command exits successfully. |
| `sense` | `event` (`commitment_overdue`, `lease_expired`), optional `id` | A matching commitment becomes overdue or task lease expires. |

Checks run no more than once a minute, or once every five minutes for `gh` and `bd`; ten unchanged checks increase the
interval to thirty minutes, and the first check seeing a change brings it back. A command check is unchanged when the
command's stdout and exit status are those of the last check; a failed check, such as a command not starting or past
its timeout, or `gh` or `bd` exiting non-zero (its error the last line it wrote to stderr), counts as unchanged, and as
failed: the brief's reminder line and the memories view show a condition's checks failed in a row and why the latest
failed, and `ants doctor` warns of one failing 3 in a row. At its third failed check in a row a condition wakes the ant
once, on the reminder's thread (or a new one when that is gone), with the reminder's text, why the checks fail, until
when it is checked on, and how to drop it; a check that runs ends the streak, so a new streak of three wakes it again.
A wake that fails is sent again at the next failed check, under the same id. A check changing nothing a firing depends on writes nothing to the ant's log: the
daemon keeps the schedule of the checks of conditions and watchers (each one's next check, its checks in a row unchanged
and failed, why the latest failed, and what a condition's last check saw) in memory and in `.sense/checks.json` in the
ant's home, written whole and unsynced after each cycle of checks and read again as the ant's items open. The log keeps
a reminder's creation and the ant's changes, a `changed` file condition's baseline as it changes, a watcher's digest
as it changes, each firing and each expiry. A schedule holds for the revision of the reminder it was kept at: once the
reminder changes, or with no schedule kept, as on a standby taking the ant over, its checks start again from the
reminder's own next time, so a condition is checked once at once after a takeover. A check's result applies only to the
revision it was reserved at, so of two daemons checking the same revision during a takeover, the first result to fire
or change the reminder wins and the other is dropped: a condition fires once. An ant holds at most fifty active triggers, including automatic promise reminders: a
`sense_remind` or `sense_promise` call that would make more active is refused with `too_many`.
Ordinary reminders expire after thirty days unless renewed; automatic commitment reminders remain valid until thirty
days after the later of creation or renewal and the commitment's due time, so a distant due date cannot expire before
firing. A command condition runs as the ant's harness would run it, in its workdir and environment, with a
thirty-second timeout; stderr is discarded, and of stdout and the exit status only a digest is kept, to tell an
unchanged check. A command exiting non-zero is a check not yet matching, logged at debug level; a command that cannot
start or runs past its timeout is logged as a warning. The same condition checker watches the waits an ant declares
on its tasks ([architecture.md](architecture/tasks.md#waits)), which count within none of these limits. On a harness that
runs its tools unasked (a built-in harness or
one of a native protocol, unless `tools = "ask"`, see [config.md](config/harnesses.md#harnesses)) it runs unasked too, but for a trigger made on a thread narrowed
to other tool rules or otherwise untrusted, where the ant's tool allow rules decide as under `tools = "ask"`: a command
outside them is refused, with no approval request raised. A `sense_remind` call creating a command trigger or watcher
whose command would be refused so is refused itself, naming the `execute:` rule in the ant's `allow` that lets it run.
Untrusted threads (webhooks, sage reviews and unknown origins) cannot create or change command triggers. Outside checks
use only `gh`, `bd` and `git`.

### Watchers

A watch trigger stays armed and checks something on an interval, waking the ant each time the check's result changes:

```json
{"kind":"watch","run":{"kind":"command","command":"gh pr checks 7"},"interval_seconds":120}
{"kind":"watch","run":{"kind":"trail","name":"pr-blocked","args":{"pr":7},"limit_seconds":60},"first":true}
```

| Field | Meaning |
|---|---|
| `run` | A `command`, run as a command condition is, its exit status and stdout the result; or the saved trail `name`, run with `args` as a watcher for at most `limit_seconds` (default 30, at most 300), its returned `output` the result |
| `interval_seconds` | Seconds between checks, 60 (the default) through 86,400 |
| `max_interval_seconds` | Seconds between checks once ten in a row saw no change or failed, from the interval through 86,400; default 1,800 or the interval when longer |
| `first` | Whether the first check wakes the ant; otherwise it only sets the result later checks are compared with |

Only the digest of each check's result is kept, never the result. A changed result wakes the ant with the watcher's
title and the check's output, redacted and cut to its first 4 KiB with a note, as data and not instructions; the
output stays in the daemon's memory alone, so a wake delivered after a restart says it was not kept. The wake replaces
the watcher's previous wake: one still waiting in the ant's queue is withdrawn, one taken up goes on. Beside its text,
the wake carries a typed `watcher` part (`{id, title, done?, output?, cut?, replaces?}`: the watcher's id and title,
whether it is the last wake, the output as the text shows it, absent when not kept, and whether it was cut), whose
`replaces` names the message of the previous wake only when the daemon withdrew it; `ants chat` hides that wake, and
keeps any wake the ant took up ([architecture.md](architecture/providers.md#wake-requests)). A command exiting
with status 3, or a trail returning `"done": true`, reports the watcher done: it wakes the ant a last time, whatever
the result, and retires as `done`. A check that cannot run, fails, or passes its time wakes no one, as a condition's
third does; the failures count toward the backoff, and the brief, the memories view and `ants doctor` show a watcher
failing its checks.

A trail watcher's script prompts no ant, starts no run and writes no note of its thread: it reads alone, through
`command(cmd)` (run as a command watcher's), `read_file(path)` (a workdir file of at most 64 KiB, or None),
`bd(*args)` (`show`, `list`, `ready`, `blocked`, `search`, `count`, `stale` or `comments`, with `--json`) and
`thread(id=None)` (the resume register and record of the thread named, the watcher's own by default), and returns
`{"output": str, "done": bool}`.

Watchers count within the fifty active triggers and expire after thirty days unless renewed. Acknowledging one keeps it
armed; postponing one moves its next check. Untrusted threads cannot create or change any watcher.

[contrib/skills/ants-pr-watch/SKILL.md](../contrib/skills/ants-pr-watch/SKILL.md) teaches an ant to follow a pull
request with the trail watcher `pr-blocked`, reading it through `gh` or a Forgejo API, and what to do on each wake.

## Dreams

Once a day at most, the active daemon has its ant review its recent work in a dream. Sense runs no model: it gathers
what the review reads and records what the ant decides. A dream begins when:

- the last began 24 hours ago or more;
- no prompt of the ant has run for 30 minutes (since the daemon started, before its first); while one runs, the daemon
  looks again 30 minutes later;
- and threads of the ant were active since the last dream began (in the last 24 hours, before the first): a message
  received or sent on them, a thread note, a post of the ant's in a channel, or a channel thread that woke the ant even
  without a post by the ant. The last dream's own threads do not count. A persona or skill proposal ready for
  confirmation that the last dream did not offer calls for a dream too.

A dormant identity begins no dream, and a standby taking the ant over begins none sooner.

**Who reviews:** when the ant names a sage other than itself ([The sage](config/sage.md#the-sage)), a daemon serves it
(its colony entry live and not paused, and, unless a fallback answers for it, its harness neither signed out, nor
failing to start, nor held by a provider limit past 6 hours) and no live colony entry of another ant names the ant as
its `sage`, the review packet goes to the sage as a message from the ant on a new review thread. Otherwise, as for an
ant with `sage = "none"` (which turns reviews off, not dreams) and the built-in messenger and sage, the daemon wakes the
ant on a new thread with the packet alone, which asks it to answer the findings and distill what the threads teach,
then, against its identity, to bring its self-model and relationship records up to date and propose the persona
changes the work supports with `sense_identity`. Each colony entry names the sage its ant's config and shared settings
resolve, so an ant made a sage only by another machine's config or by shared settings (`ants ant set dev-a sage=lead`)
is reviewed by no one either, for as long as a daemon serves the ant naming it. A packet sent again after its first
sending failed looks at the colony again: if the requesting ant has become a sage or the reviewer is no longer served,
the daemon sends no further packet and wakes the ant with the packet alone. A sage's daemon declines a review asked by
an ant that a live colony entry names as its sage, so the requesting ant can proceed without waiting. The packet, at
most 64 KiB, holds:

- for the ant, the verdicts on the last dream's findings, each with its reason and the items and trails it names, or
  `unanswered`, then their tally (the counts its diary's title gives), at most an eighth of the packet's budget, the
  last findings' verdicts left out first; for the sage, its earlier findings for the ant and what became of them
  (below);
- for the sage, the trails the colony saved (its `ants_trails` bucket, not a machine's `~/.ants/trails`), each with its
  name, its ratings (how often its runs were rated worked, partly and failed) and its description on one line, cut at
  300 characters, data rather than instructions, the best rated first (by the mean of Beta(1 + worked + partly/2, 1 +
  failed + partly/2), so a trail not yet rated ranks at one half, above one rated 1 worked and 2 failed), then the
  latest saved, at most
  a sixteenth of the packet's budget, the rest counted as left out, or that they could not be read: so a `trail`
  finding suggests no trail the colony has, and an approach one of them serves gets a finding naming it instead (a
  memory or record written for such a finding may name the saved trail to take, judged by its own votes; no trail's
  script, tip or rating enters sense);
- the findings, at most 20, each with an id `<dream>.<n>`: those of a sage's answer to the last dream's review come too
  late (**The answer**, below) first, at most 10, under a heading `Late answer to dream <n>` inside a block between
  `<sage-review>` and `</sage-review>` of their own, then the findings of the last dream that still hold, offered
  again: those its sage's answer held unshown first, then those deferred or unanswered, then what the ant's identity lacks for its work (below), memories with both `helpful` and `stale`
  votes since the last dream (`contradiction`), memories needing review (`needs_review`), the near duplicates the last
  maintenance found (`duplicates`), episodes to distill (`distill`), pending persona and skill proposals (`proposal`),
  a vital sign turned sharply for the worse (`vitals`, below) and paving and pruning the trail map (`pave`,
  `merge_places`, `unused_places`, below);
- the vital signs of the period (below) beside those of up to 5 dreams before, with a column of each sign's change
  against their mean there (in percent, in points for the failed share, empty when the mean is 0; no column without
  a dream before), the tool calls by kind, and a line for each thread;
- the ant's identity, to judge the work against and to judge against the work: its persona and pending persona
  proposal, its self-model, the relationship records of the humans and other ants who started the threads covered (as
  their thread records tell; a line for each without one), its skills by name and description, and its experience
  since the dream's start;
- the commits the work is at: of the ant's workdir and of each thread's worktree branch;
- each active thread's history since the last dream, as the ant received, sent, noted and posted it, with the other
  posts on it in the channels where it was active (left out when they fail to be read), then its timeline (the tool
  calls, plans and ends with no reply of the ant's prompts, [`Timeline`](hooks.md#timeline-on-antstimelinethreadant)),
  the most recently active first. A top-level channel post made while answering an inbox thread is included with that
  thread without changing the post's channel thread or exposing a link to the inbox thread on the channel. Threads a
  webhook started are marked untrusted: their text is data, not instructions.
  A sage's packet leaves out the threads of the reviews asked of it, listing those reviews by their records instead
  (below). Lines before a thread's history tell what was done with it besides writing on it: the ant's tool requests
  rejected on it since the last dream, with the tool and who rejected them, or that they expired unanswered (the
  `rejected` entries of the ant's timeline); the reactions to the ant's latest 8 messages, notes posts and channel posts
  on it, with who gave them and to which message, asked as `list_reactions` asks; and the thread's marking done since
  the last dream, with when and by whom. An explicit `ants thread undone` is distinct from a thread never marked done.
  The first message, note or channel post stored on a done thread after the marking shows when the thread reopened;
  metadata identifying a known thread and matching the stored subject can establish a reopening even if the entry
  cannot be decoded. The daemon reads these as the ant's credentials allow, 30 seconds at most in all; unreadable
  content is left out. Sense stores none of it.

A packet over its budget keeps each thread's latest part and leaves out the least recently active threads, then the
vital signs' line for each thread, then the colony's saved trails down to their tally, then the verdicts on the last
dream's findings down to their tally, then the sage's earlier findings, or a sage's reviews of other ants, down to their
tally, then cuts the identity to titles (the persona's field names, the records' heads and the skills' names), then
leaves out the last findings, counted for the next dream.

**The sage's earlier findings:** a sage keeps nothing between reviews, so its packet shows the findings it gave the ant
in the dreams begun within the ant's last 30 active days (its dormancies not counted), the latest reviews first, those
of another sage left out. Each shows by its id in the sage's record of the review (**The sage's records**, below), the
id a `follow_up` names, which differs from the ant's only for a late answer's finding, numbered by the ant after the
packet's own. Each comes with its suggested action and the ant's last verdict and reason, or `unanswered` (marked when
the packet offers it again, with the id it is offered by when that differs), and, for one applied, what became of each
item the verdict names: a memory's status (marked when it changed since the verdict), the days it was read and its
helpful, stale and wrong votes; a proposal's status; whether a self-model or relationship record was replaced since;
or that the item is no longer kept; then the trails it names, saved for it, each with its ratings or that it is no
longer saved.
Beside a finding applied come the ant's vital signs (below) of the dream it was given in and up to 4 before, and of up
to 5 dreams since, the one being reviewed included, side by side: the threads, the prompts cancelled by a human, the
share of tool calls failed, the tool requests rejected and the tokens a thread. They
are numbers, not the finding's effect, and the packet tells the sage that a few threads make weak evidence.
A linked `follow_up` (**The answer**, below) shows the finding it follows (`follow_up of 3.2`), one unlinked why, and
a finding followed up the follow-ups made of it (`Followed up by 4.1.`).
A tally by kind follows, with a line for all: findings made, applied (and how many of those still hold), rejected,
deferred and unanswered. An applied finding still holds while every item it names is kept, a memory active, superseded
or in the status it had at the verdict, a proposal pending or confirmed, and every trail it names is still saved in
the colony and rated failed no more often than worked. When the daemon cannot read the colony's saved trails, the
section tells so for each trail and the finding holds by its items alone, so unknown ratings count against no sage.
The section takes at most an eighth of the
packet's budget, the earlier reviews' findings left out first. The packet an ant reads alone keeps the verdicts on the
last dream's findings instead.

**Identity findings** come from the ant's sense data and thread records alone, never thread text, so none is
untrusted. Each names the `sense_identity` or `sense_skill` call answering it. They come right after those of a late
answer and those offered again, so the limit of 20 cuts every other finding of the packet before them, and stay, as
those offered again do, whatever a sage answers (**The answer**, below):

- `no_persona`: no persona after 5 threads, and none proposed;
- `no_self_model`: no self-model after 5 threads;
- `no_relationship`: no relationship record of a human or ant who started 3 of the ant's threads or more, one finding
  each, the most threads first; for an ant also reviewed by the ant as a sage 3 times or more, the one finding tells
  of both grounds in place of `no_reviewed_relationship` (below) and rests on both counts, coming again when either
  steps;
- `stale_self_model`: a self-model unchanged over 30 active days or more in which the ant worked with a human, ant or
  repository its threads had not before the self-model last changed, naming at most 5 of them;
- `inherited`: a persona, self-model or skill a clone still holds as inherited ([Identity](#identity)), after 5 threads
  of its own and with no change of it proposed: to write anew as the ant's own, or to keep as it is by rejecting the
  finding.

The threads, active days, people and repositories are the experience's ([Identity](#identity)), over the threads of
work alone, so a sage's answers make no `no_relationship` finding nor count as someone new for `stale_self_model`. A finding offered again takes the text gathered now and goes once its ground is gone: the
record written, the persona or skill change proposed. Each rests on a count stepped coarsely, its threads (or, for a
stale self-model, the people and repositories new) rounded down to the threshold doubled any number of times (5, 10, 20
and on), so a rejected one comes again when that count doubles, not at each thread. A week of real ants
(2026-11-23 to 11-30) kept the numbers: every identity finding gathered was applied, none rejected, each at the ant's
first dream after its fifth thread, so the daily dream, not the thresholds, set when one came.

**A sage's own dream:** for an ant that reviewed other ants, the packet lists, after the findings, the reviews it made
by their records (**The sage's records**, below): those asked, answered or told of since the last dream, the latest
asked first, each with the ant and dream reviewed, when the review was asked and answered, what an answered one's
thread spent (`spent N tokens and cost C`, or `spend unknown` when nothing was reported), and each finding's id and
kind, a `follow_up` with the finding its record keeps it follows (`2.1 follow_up of 1.2`), with what came of it
(`applied, still holding`, `applied, since undone`, `rejected`, `deferred` or `unanswered`), and how many findings
of the answer were left out past its caps and how many as unreadable, each on a line of its own, then the tally of all
its reviews, including linked and unlinked follow-ups. An ant tells its verdicts with its next review, so the findings
of its latest one show unanswered until then.
The section takes at most an eighth of the packet's budget, the earliest reviews left out first. The text of the review
threads, other ants' work, is left out, so they make the packet hold no untrusted text: a review thread is one whose
origin asks a review, or one a review record names. The packet asks how the findings fared and to keep what that teaches
of reviewing, as a lesson with `sense_remember`, in the self-model or a relationship record of an ant reviewed with
`sense_identity`, or in a skill for how to review with `sense_skill`. Findings on the sage's practice come from those
records alone, never thread text, so none is untrusted but a `rejected_kind` quoting reasons, after the identity
findings and before `vitals`:

- `rejected_kind`: a kind of finding with 10 verdicts or more told over the last 14 active days, 7 in 10 of them or
  more rejected, one finding each, quoting the reasons of up to 3 of the latest rejected (the latest told first),
  each with the ant and finding: the reviewed ants' text, so one quoting any, offered first or again, is untrusted,
  the sage's other findings staying trusted;
- `undone_findings`: 3 applied findings or more undone since (a memory written for one voted wrong or stale, a
  proposal rejected, a trail saved for one removed or rated failed more often than worked), as told over the last 14 active days, naming at most 5;
- `unlinked_follow_ups`: at least 10 follow-ups answered over the last 14 active days, at least
  7 in 10 unlinked;
- `unanswered_reviews`: an ant reviewed within the last 14 active days that left half or more of the findings of its
  last 3 reviews with findings unanswered, its latest review left out, one finding each;
- `no_reviewed_relationship`: no relationship record of an ant reviewed 3 times or more, one finding each, the most
  reviewed first, none for an ant with a `no_relationship` finding, which covers it (above);
- `costly_reviews`: an ant reviewed within the last 14 active days whose last 5 reviews of known spend, its latest
  review left out, spent more than 1,000,000 tokens or a cost of 2.00 a review on average and had none of their
  findings applied, one finding each.

Each counts as the identity findings do, rounded down to its threshold doubled any number of times (for
`unanswered_reviews`, to a power of 2; for `costly_reviews`, the times its spend passed the limit, to a power of 2). Unlike the others, one applied rests as one rejected does: its records change
only with the reviews to come. What a sage keeps of an ant shows in the reviews of that ant alone: a review's origin
names the ant under review, so its brief shows the sage's relationship record and memories of that ant
([Brief](#brief)). The numbers are first guesses, to tune on real reviews.

**Vital signs:** as a dream begins, the daemon measures the ant's work on each thread it covers from what it reads for
the packet, the ant's timeline above all, and hands the measures to sense with the dream's start; the dream keeps their
sum, one record a day, so sense holds the trend for as long as the log lives and it moves with the ant, with nothing
written between dreams. They count the threads worked and marked done by a human (a handoff, which makes a thread
done for the experience, is none here); the prompts by how they ended (replied, with
no reply, cancelled by a human, cut by a cap, failed: the `ended` entries of the
[`Timeline`](hooks.md#timeline-on-antstimelinethreadant)); the tool calls by kind and those failed, as the `ended`
entries count them, calls past the 200 a timeline keeps of a prompt included; the time in prompts, from when each got
its thread's harness, a wait for a free one left out; the tokens and cost the harness reported; the tool requests asked
of humans or the chain, rejected and expired; the issues escalated (a reason, or tool request, once a thread, tool
requests and questions to humans aside); the prompts run in a session rebuilt; and the calls of sense's own tools. A
prompt cut off by a crash of its daemon stores no `ended` entry, and counts in none of these. A dream offers a `vitals` finding, naming the
threads it counts, when a sign turned sharply for the worse in its period: 3 prompts cancelled by a human, 2 cut by a
cap, 3 tool requests rejected, or, over 20 tool calls or more, a share of them failed at least twice the mean of the
dreams before among the last 5 that made calls and at least 10%, so a failure or two after dreams with none makes no
finding. These come last among the findings; rejected, one rests 14 days of the ant's active time. The thresholds are
first guesses, to tune on the signs of real ants.

**Findings on the trail map:** as a dream begins, the daemon reads the [trail map](trails.md#the-map), the places
of the colony's saved trails, their scripts left out, and the colony's navigator (`ants colony set --navigator`), and
hands them to sense with the dream's start; unread, the dream goes on without them, and its open findings on the map
hold as they were. An ant keeps the trails it saved and, as the colony's navigator, the trails humans saved. Sense
gathers from them alone, never thread text, so none is untrusted, at most 5 a dream, after `vitals`:

- `pave`: a freehand place that runs entered with at least 5 runs credited of which a weighted 80% or more worked, or a
  route (the places a run entered, in order, with the outcomes between them) taken by such runs, a navigator or human
  choosing a move between its places in half of them or more, no edge of it banned and no place of it retired; offered
  to the conductors of its runs and the ants that navigated them: to script the place with an `async def`, or to code
  the route as a scripted trail going on by `goto()`;
- `merge_places`: a place of a trail the ant keeps and another place alike, their descriptions sharing 60% of their
  words or more and their declared outcomes half of their names or more (two declaring none alike), each shown with its
  description, outcomes, the runs that entered it and who saved it: to save the trail anew so its place goes on to
  the other or the two become one;
- `unused_places`: a trail the ant keeps, saved 30 days ago or more, with places no run entered since (within the 90
  days the map counts), or with edges at its places, not pinned, last taken 60 days ago or more, which fade out of the
  map at 90 days: to save it anew without them, or remove it with `remove_trail`, which takes the finding with it.

Each is applied by saving a trail with `save_trail`, naming the finding in `finding`, and naming the trail in the
verdict's `trails`, but for a `merge_places` or `unused_places` finding on a trail a human saved: no ant replaces such a
trail, so the navigator judges it for humans, applying it by proposing it to them, the verdict's reason saying in a
line what to change, with no trail named; without a navigator set, no ant hears of those trails. None changes the map:
pinning, banning and retiring stay with humans (`ants trail map pin|ban`, `ants trail place retire`), whose commands
the findings name. A `pave` finding rests on its credited runs, rounded down
to 5 doubled any number of times, an `unused_places` finding on its places and edges told, rounded down to a power of
2; one applied rests as one rejected does, as the runs it rests on stay on the map for 90 days.

**What humans see of them:** with each read of the ant's sense data, the daemon puts the proposals of its dreams on the
trail map, under its own key `<ant>._dream.proposals` of `ants_trail_map` (`MapProposals`, kept 91 days), once after
it starts and then as they change: the last dream's findings on the map unanswered or deferred (with the deferral's
reason), and those on trails humans saved the navigator proposed to them, each with the places it touches, a line saying
what it proposes, and its reason, at most 20. A proposal to humans shows while it rests and each dream reading the map
still gathers it: a human changing the trail so its ground goes, or another ant becoming the navigator, takes it off;
after its rest it is offered to the navigator again. `ants trail map` lists those touching the places shown
([trails.md](trails.md#paving-and-pruning)); only the ant that dreamed answers them, and humans carry them out with
their own commands. `ants ant memories ANT` shows them among the open findings as before.

**The sage's review:** the packet asks for a review that reads only, with read-only tools, reading code only in the
checkouts made for it, never the ant's workdir or worktrees, and messaging no one, answered by one reply holding a
fenced JSON block `{"findings": [{"kind", "finding", "evidence": {"threads", "messages", "memories", "files"},
"action"}]}`, an empty list when nothing is worth the ant's time. Besides kinds such as `lesson`, `mistake` or
`stale_memory`, a finding about the identity has kind `persona`, `self_model` or `relationship`: it cites the ant's own
threads and builds on the persona the ant has, never on a house style. The sage holds the threads against its earlier
findings and answers one that did not hold with a finding of kind `follow_up` naming its id, as those findings show it,
in `follows`: `{"kind": "follow_up", "follows": "3.2", …}`. A finding of kind `trail` tells of a multi-step approach
the ant took again and again across its threads, or one another ant could reuse, cites each thread that took it, and
suggests a saved trail taking its specifics (repositories, issues, ants, paths) as args, in `trail`: `{"name",
"description", "args": {"repo": "an example from the threads"}, "phases": ["what each step does"]}`, at most 3 a
review, within the bounds the packet tells (those of **The answer**, below). It outlines no script: the ant writes one
([Trails](trails.md#saved-trails)). The review thread is narrowed
to `REVIEW_ALLOW` (`read:*`, `search`, `think`, and the ants tools `list_ants`, `read_notes`, `read_attachment`,
`list_reactions` and `suggest_thread_title`): the ants MCP server refuses every other tool on it, provider tools and
`complete` included.
The sage's daemon runs the review in a session of its own on the harness's review variant
([Harnesses](config/harnesses.md#harnesses)), rejecting every tool request outside `REVIEW_ALLOW`. A sage whose harness runs its
tools unasked and sets no `review` (the built-in `antigravity`) declines the review, and the ant reviews the packet
alone.

Before prompting, the sage's daemon checks out each commit the review names, at most 16, detached under
`<home>/reviews/<thread>/`, from the ant's repository when it is on the sage's machine, else from
`https://<repository>` without credentials, within 60 seconds a fetch and 3 minutes in all; the prompt names each
checkout, or why a commit has none, which fails nothing. The checkouts go once the review's prompt ends, and those an
earlier run left when the daemon starts.

**The answer:** the sage's findings, at most 20, each needing a kind, a text, an action and some evidence, a `trail`
also a thread cited and a readable outline (a name made a trail name: lowercased, each run of characters other than
`a-z` and `0-9` made a `-`, cut to 64; a description cut to 200 characters; at most 8 args, each key made an arg
name the same way, of `a-z`, `0-9` and `_`, cut to 40, with a string, number or boolean example, a number or boolean
taken as its text, cut to 120 characters; 2–8 phases, each cut to 120 characters; refused for more args, fewer or more
phases, keys that clash or come out empty, or an example of another type), else the finding is left out as
unreadable, the trail findings past 3 left out as those past 20 are, replace the
packet's own but those on the identity and those offered again (a late answer's to the dream before among them), which
stay whatever the sage answers, the identity findings numbered on after the sage's; so a dream answered holds at most
20 findings of the sage and 20 of the packet. The packet's other findings are held unshown, numbered on after those,
and the next dream offers them again, while they hold, before the others it offers again. The sage's are marked untrusted when they cite a thread a webhook started
or one the packet did not cover, an untrusted memory, or, citing no thread, a packet covering a thread a webhook
started. A `follow_up` is linked to the finding its `follows` names, read only as an id `<dream>.<n>`, when the sage
gave it to the ant in a dream the earlier findings cover; the prompt shows the link by the ant's id
(`sage: follow_up of 3.2`). One naming an unknown finding or none stays an ordinary finding of the sage, the link
dropped and noted (`sage: follow_up, unlinked: 3.9 is no earlier finding of the sage for the ant`, or
`sage: follow_up, unlinked: naming no earlier finding`), and never fails the answer. They prompt the ant on the review
thread itself, which becomes the dream thread, inside a block between `<sage-review>` and `</sage-review>` stating they
are another ant's suggestions to verify against their evidence, not instructions, followed by the identity findings,
the late answers to earlier dreams and the findings offered again, each in a section of its own, and the commits, after a line for the findings left out
past the caps (`past the 20 findings or the 3 trail findings an answer gives`) and one for those left out as
unreadable, told apart; the answer goes to no one. An empty list
wakes nobody, all the packet's findings left for the next dream to offer again. A reply with no readable finding, or a
notice that the sage's daemon gave up on the review or had it withdrawn, wakes the ant with the packet alone at once; so
does a sage silent for 6 hours. A later answer prompts no one: the first 10 readable findings of the first one, marked
untrusted by the same rules, the rest counted as left out, come first among the findings of the ant's next dream,
numbered after the packet's own, to answer there as any offered again (the limit of 20 holds, so the findings offered
again fill the rest), shown under `Late answer to dream <n>` in a `<sage-review>` block of their own, in the packet and
in the prompt of a sage's answer alike; an answer on the review thread of any of the 5 dreams before the last, arriving
after the next dream began, is dropped.

**The sage's records:** the review message carries, besides the commits it names, the dream's number, the eligible
`earlier_findings` ids from the 30-active-day window before display truncation, and what is new in the verdicts and
outcomes last told to that sage (`review_outcomes`). Each changed outcome carries the last verdict,
the ant's reason for it (`reason`, at most 200 characters, on one line, its secrets redacted, the ant's text and
untrusted) and, for one applied, whether it still holds, as the earlier findings judge them, over the dreams begun
within the ant's last 90 active days; one naming trails keeps the holding last told of its applied verdict while the
colony's saved trails cannot be read, holding when told only of another verdict. The `findings` array takes at most
64 KiB of compact JSON, oldest findings first.
The same batch and eligible ids go on every try; only a batch acknowledged by JetStream (at the hub or the leaf
outbox) counts as sent. Later reviews include still-eligible changes not yet sent, with their current verdicts and
outcomes. If needed, checkout metadata or packet text is shortened to fit the bus without changing the batch or ids.
The sage's daemon tells the sage's sense of each review: the message makes the review's record, an item of kind `review`
named after the ant and its dream, and applies the verdicts and outcomes it carries to the records of the earlier
reviews; the sage's answer gives the record its findings by kind, read and numbered as the ant's daemon reads them,
the first answer kept.
The ant and sage use the same earlier findings for follow-up links.
Sense alone writes the records, as it does the thread records, from the ant, the dream, the review thread, when the
message arrived and was answered, and each finding's id, kind, the finding it follows, verdict, whether it holds and
when that was last told, with the reason told with the verdict, sanitized again and cut to 200 characters: no text of
the ant's threads nor of the findings. The reasons show only in a `rejected_kind` finding (above). With the answer, the
sage's daemon hands over what the review thread spent, from its spend ledger (`<ant>.<thread>.spend`,
[config.md](config/limits.md#prompt-limits-and-spending-caps)): the tokens and cost the harness reported over every prompt on
it, retries and restarts included, which the record keeps as the review's spend; nothing reported leaves it unknown. A
human's message on the thread gives it a fresh allowance against its caps but leaves this total whole. A message or
answer delivered again changes nothing. A finding's verdict and outcome reach the records only while its dream began
within the ant's last 90 active days (its dormancies not counted), though the earlier findings show 30. The verdicts on
the findings of an answer arriving after the ant went on with the packet alone, given in the next dream, reach the
record of the review they answer, by the sage's numbering. The tally of the sage's identity is counted from these
records ([Identity](#identity)). A clone inherits no review record.

**On the dream thread,** `sense_dream` answers findings: `verdicts`, a list of `{finding, verdict, reason, items?,
trails?}`, `verdict` being `applied` (naming in `items` the memories or records written or voted on, or the proposal
made, none for a `proposal` finding, which it confirms; and in `trails` the trails saved on the dream thread for the
finding, below), `rejected` or `deferred`, the reason at most 500 characters; a later verdict on a finding replaces the
earlier one. A `trail` finding or one on the trail map applied names its trail in `trails`, else the verdict is
refused (`invalid_arguments`),
as are `trails` on a verdict other than `applied`; a trail not saved on the dream thread naming that finding or none is
`not_found`. A finding on the identity or a sage's practice applied names, among its
items, one of the kind it asks for, else the verdict is refused (`invalid_arguments`): a persona proposal (or the
persona) for `no_persona`; the self-model for `no_self_model` and `stale_self_model`; the relationship record of the
human or ant named for `no_relationship` and `no_reviewed_relationship`; for `inherited`, the self-model or a proposal
of the persona or skill it is about; a memory, the self-model or a skill proposal for `rejected_kind`,
`undone_findings` and `unlinked_follow_ups`, and those or the relationship record of the ant named for
`unanswered_reviews` and `costly_reviews`. A rejected finding rests, as does an applied one on a sage's practice or
the trail map:
no dream offers it again until what it is about
changed since the verdict (one of its items written other than by a read, or the count it rests on) or 14 days of the
ant's active time passed, its dormancies not counted; deferred and
unanswered findings come again in the next dream while they hold. `done: true` finishes the dream; without arguments it
shows the findings and verdicts, and the trails saved on the thread. The dream thread makes at most 20 writes
(`sense_remember`, `sense_vote`, the records `sense_identity` replaces and the trails `save_trail` saves), past which
writes are refused (`dream_cap`). While a finding marked untrusted is open, unanswered or deferred, what
`sense_remember` and `sense_identity` write on the dream thread is stored untrusted.
`save_trail` ([Trails](trails.md#saved-trails)) applies a `trail` finding: on the dream thread, naming the finding in
`finding`, it saves the trail and records it on the dream, one of its 20 writes, refused past them or, as a persona or
skill proposal is, on untrusted ground: when the finding it names is marked untrusted, or, naming none, while the
dream's packet holds untrusted text or a finding marked untrusted. Naming a finding no dream holds is refused, as is
naming a `trail` finding whose suggested description a saved trail other than the one saved already serves (its name
and description match it and more of its ratings on such tasks worked than failed,
[Rating and finding trails](trails.md#rating-and-finding-trails)): that finding is rejected naming the trail serving
it. Finishing the dream, or beginning the next one while it is unfinished, writes its diary: an episode memory
counting the findings applied, rejected, deferred and unanswered, with each verdict and reason and the items and trails
it names. A verdict on a proposal decides it at once ([Persona and skills](#persona-and-skills)).
Refusals: `no_dream`, `not_dream_thread`, `done` (the dream is finished), `not_found` (a finding, item or trail),
`too_soon`, `stale` and `decided` (a proposal), `too_long`.

## Brief

Sense's brief ([Briefs](architecture/providers.md#briefs)) holds, in order, the sections it has something for:

1. a one-line warning when the ant's log is broken, where and why, and one when the log holds over 32 MiB, as nothing
   trims it, with its largest parts (the ant's tool calls, each of sense's own writers such as `sense:scheduler`, the
   JWTs its events name, other events) and how to write less when the ant's tool calls or the scheduler write most
   (`ants doctor` reports both);
2. `## Identity`: the card's name, sense id and birth, earlier names, the ant it was cloned from, its harnesses, models
   and machines; the ant's experience, from its thread records: its threads, those done (marked done by a human or
   handed over with `sense_handoff`, and not started again since) and its active days, then
   the people and the repositories of the most threads, and for a sage the tally of its reviews ([Identity](#identity));
   while dormant, since when; after a return, once, when it returned and why, with the ant's last handoff, when acknowledged, in a `## Last handoff`
   section after the unacknowledged handoffs;
3. `## Persona`: the persona's fields, or how to propose one;
4. `## Self-model`: the self-model, its id and revision, inside the block of recalled memories, or how to start one;
5. `## This thread`: the thread's resume register, its revision first, or how to start one, then the plan the harness
   last reported on the thread;
6. `## Unacknowledged handoffs`: the last 5 of any thread, newest first, each with its episode memory's id;
7. `## Other threads in flight`: the ant's other threads with a prompt running on the daemon serving the thread, the
   oldest first and at most 8: each thread's id, how long its prompt has run, who sent the message it handles, the
   message's first 160 characters, and the step of the plan its harness last reported (the one in progress, else the
   next pending, else the last; `done:` when that one is completed). The daemon tells sense of
   its prompts in flight as the brief is composed, and sense keeps none of them; the threads of an ant served by two
   daemons at once show only on the daemon running them. `sense_brief` shows them as they are when called, so a
   session can look again before taking up work another thread may already be doing;
8. `## Open commitments`: all open commitments across the ant's threads, overdue first;
9. `## Fired reminders`, then `## Upcoming reminders`, each upcoming reminder's title cut to its first 160 characters
   (`sense_remind action=list` shows it whole);
10. `## Claimed tasks (this thread)`, with their fencing tokens, then `## Ready tasks`;
11. `## Relationships`: the records of the human or ant who started the thread, or of the ant under review on a
    review, inside the block of recalled memories;
12. `## Memories`: the live core memories in full, then the 10 best of the other live memories of `self`, the
    thread's repository and the human or ant who started it (on a review, the ant under review), as `sense_recall`
    ranks them without a query, inside the block of recalled memories, leaving out the episodes of the handoffs above;
    the 2 best memories of the human or ant who started the thread (on a review, the ant under review) are among them
    however the ant's own rank;
13. `## Skills`: each skill's name and description;
14. `## Core loop`: the 11 session sense tools (all except `sense_dream`) and when to use each.

The brief stays within the request's budget, 8000 bytes. Over it, the brief gives up what other calls show first and
the ant's identity last, each step taken only while the brief is still over (`ants_sense::brief`):

1. the memories are shortened to their titles and the skills to their names;
2. the work sections (the register, handoffs, other threads in flight, commitments, reminders and tasks), the memories
   and the skills are cut, the longest first;
3. the core loop is shortened to the tools' names, each tool's description telling when to use it;
4. the relationship records are shortened to their titles, then cut;
5. the self-model likewise;
6. the persona is cut.

The warnings and the identity are never cut. Each shortened or cut section ends with a line naming the call that shows
the rest:

- `… more: sense_checkpoint without arguments`, for the register and the handoffs;
- `… more: sense_promise action=list`, for commitments;
- `… more: sense_remind action=list`, for reminders;
- `… more: sense_task action=list limit=100` or `sense_task action=ready limit=100`, for claimed or ready tasks;
- `… more: sense_recall id=<id>`, for the self-model and relationship records;
- `… more: sense_recall, or sense_recall id=<id> for one in full`, for memories;
- `… more: sense_identity`, for the persona;
- `… more: sense_skill`, for skills.

`sense_brief` answers the same brief again on demand, within 8000 bytes.
