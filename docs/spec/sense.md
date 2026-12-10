# Sense

Sense is the built-in provider of each ant's identity, memory and personal work. It gives an ant one identity that lasts
across sessions, harnesses and machines. It remembers what the ant learned, tells the ant at the start of every session
who it is and what it was doing, keeps the ant's own backlog, promises and reminders, and lets the ant grow from its
work through daily dreams reviewed by another ant, its sage.

Sense exists because an ant otherwise starts each session as a stranger to itself. quang made [sense] "a core part of
ants" behind "a generic interface so other system can also replace" it (quang, 2026-11-17, ants-kuct4), and wants "each
ant to develop unique identity through sense as it works" (quang, 2026-11-18, ants-lxctt).

Humans and operators see sense through `ants ant memories`, the memories pane of `ants chat` and `ants doctor`. The
ant's config and session start are [ants.md](ants.md); shared work is [tasks.md](tasks.md); the colony, where a profile
is published, and the life of an ant (add, setup, clone, move, retire, export and import) are [colony.md](colony.md);
trails are [trails.md](trails.md).

## Principles

- **Made for ants.** Sense asks nothing of humans: no approvals, gates, review queues or notifications. Each ant governs
  its own identity, memories and work (quang, 2026-11-17, ants-kuct4: "[sense] is made for ant so there should be no
  human involvement or approval"; quang, 2026-11-17, ants-x39hk.1).
- **One provider among several.** An ant uses sense unless its `provider` setting names another provider or `none`
  (quang, 2026-11-18, ants-lxctt: "sense should still be one provider among serverals"; quang, 2026-11-17, ants-3b3.53).
- **No reading of conversations.** A provider never reads an ant's messages, prompts or replies. It sees its own tool
  calls, the lifecycle events ants tells it and what the ant passes it ([docs/sense.md](../sense.md)).
- **No language model inside.** Sense neither extracts, summarizes nor embeds text. Judgment goes to ants: the ant and
  its sage (quang, 2026-11-17, ants-x39hk.13).
- **No network of its own.** Sense opens no connection itself. Its built-in condition checks run only `gh`, `bd` and
  `git` (quang, 2026-11-17, ants-x39hk.10.8); the command checks and watchers an ant sets run whatever the ant's tool
  rules allow ([docs/sense.md](../sense.md)).
- **Private data.** Only the daemon serving an ant reads or writes its sense data. Other ants see only the profile in
  the ant's colony entry, and its sage only the review packets that daemon sends it. Humans read the data only through
  `ants ant memories` and `ants ant export` (quang, 2026-11-18, ants-x39hk.11.11).

## The tools

Sense serves at most 11 tools: `sense_brief`, `sense_remember`, `sense_recall`, `sense_vote`, `sense_checkpoint`,
`sense_handoff`, `sense_promise`, `sense_remind`, `sense_identity`, `sense_skill` and `sense_dream` (quang, 2026-11-18,
ants-x39hk.14). Today it also serves `sense_task`, whose removal is planned ([Personal work](#personal-work)). Their use
is [docs/sense.md](../sense.md).

A call given an item's expected revision fails if the item has changed since, returning it as it stands, so two threads
of one ant need not overwrite each other (quang, 2026-11-17, ants-x39hk.11.3).

## Identity

Each ant has one sense identity. Its id never changes across renames, harness and model changes, moves between machines
and buses, retirement and revival, an ant added again with its earlier home taking it back (quang, 2026-11-18,
ants-x39hk.6.12). It is apart from the ant's identity in the colony, which a revocation ends
([colony.md](colony.md#how-members-are-known)).

The identity card holds the ant's names, birth, harnesses and models; sense alone writes it (quang, 2026-11-17,
ants-x39hk.6.2). Thread records come from lifecycle events and handoffs, never messages (quang, 2026-12-02,
ants-x39hk.6.21). From them the brief counts the ant's experience: threads, threads done, active days, and the people
and repositories it worked with most (quang, 2026-11-26, ants-x39hk.8.11). A thread is done when a human marks it done
or the ant writes a `sense_handoff` on it (quang, 2026-12-02, ants-x39hk.8.13).

Sense's part in the life of an ant:

- **Retirement** makes the identity dormant: its data stays, its triggers pause and its commitments stay open until
  revival (quang, 2026-11-17, ants-x39hk.6.8).
- **Adding the ant again** with a home that holds a sense id revives that identity, keeping its birth and growth (quang,
  2026-11-18, ants-x39hk.6.13).
- **Cloning** forks the identity under a new id. The clone keeps the persona, self-model, skills and memories, marked
  inherited, and drops tasks, commitments, reminders and relationship records (quang, 2026-11-18, ants-x39hk.6.15).
- **Export and import** carry the ant's sense data, skills included, to another bus under the same identity (quang,
  2026-11-17, ants-x39hk.11.8).

## Growing an identity

- **Self-model and relationship records.** The self-model is the ant's own account of itself; a relationship record is
  kept for each human or ant it works with. Both are written only through `sense_identity`, each replaced whole and
  taking effect at once (quang, 2026-11-18, ants-x39hk.6.16).
- **Persona.** The ant's values, voice, boundaries and working style, and a short profile telling the colony what the
  ant is good for (quang, 2026-11-18, ants-x39hk.6.14).
- **Skills.** Procedures the ant writes for itself through `sense_skill` (quang, 2026-11-17, ants-x39hk.6.7).

A persona or skill change is only a proposal. It takes effect when a later dream confirms it, and persona changes come
at least a day apart, so an ant's character moves slowly and on reflection
([docs/sense.md](../sense.md#persona-and-skills)).

A confirmed profile is published in the ant's colony entry (quang, 2026-11-18, ants-dnd.172). `route` uses it only to
break a tie between ants of equal standing, never as the first reason to choose an ant (quang, 2026-11-18, ants-93klj).
Confirmed skills reach each harness as it loads skills natively ([docs/sense.md](../sense.md#persona-and-skills)).

## Memories and recall

A memory has a kind (fact, lesson, decision, preference, gotcha or episode), a scope (the ant itself, a repository, a
human or another ant), a title, a body, an importance from 1 to 5 and optional citations of code (quang, 2026-11-17,
ants-x39hk.7.1). Sense checks cited code again in the ant's workdir, so a memory whose code changed is flagged instead
of trusted (quang, 2026-11-17, ants-x39hk.7.7).

- **Duplicates.** `sense_remember` refuses an exact duplicate and, unless the ant insists, a near one (quang,
  2026-11-17, ants-x39hk.7.4).
- **No overwrites.** A memory is never overwritten or hard-deleted. A new memory supersedes the old one, which stays
  linked to it (quang, 2026-11-17, ants-x39hk.7.5).
- **Recall.** `sense_recall` ranks live memories of the ant, the thread's repository and its people by text relevance,
  recency, importance and votes (quang, 2026-11-17, ants-x39hk.7.6).
- **Votes.** `sense_vote` marks a memory helpful, stale (marked for review) or wrong (retired) (quang, 2026-11-17,
  ants-x39hk.7.8).
- **Core memories** appear in every brief. They have a size cap, and a write past it is refused with the list of the
  ant's core memories (quang, 2026-11-17, ants-x39hk.7.10).
- **Imported notes.** On first use, sense imports once, as untrusted facts, the memory files of the ant's harness and
  the bd memories of its repository (quang, 2026-11-26, ants-x39hk.7.13).
- **Lexical recall only.** Sense keeps no knowledge graph or vector index. Semantic search comes only if an evaluation
  of recall on real ants threads shows lexical search falls short (quang, 2026-11-17, ants-x39hk.7.11). That evaluation
  is planned (ants-bim.1).

Daily upkeep, needing no running ant, fades unused memories until they need review, retires those left unreviewed,
rechecks citations and promotes or demotes core memories by use, recording why (quang, 2026-11-17, ants-x39hk.10.6).

## The brief

Each session that starts, resumes or is rebuilt gets the ant's brief for the thread in its first prompt, within a byte
budget (quang, 2026-11-17, ants-3b3.50.5; placement in [ants.md](ants.md)). `sense_brief` shows it again.

After any warnings, such as a broken or oversized log, the brief tells the ant who it is (identity, experience, persona,
self-model), what it was doing (this thread's resume register, unacknowledged handoffs, its other threads in flight),
what it owes (commitments, overdue first, and reminders), what it knows (relationship records of
whoever started the thread, core and top memories, skills) and its core tools (quang, 2026-11-26, ants-x39hk.8.11;
[docs/sense.md](../sense.md#brief)).

**Other threads in flight** show who sent each one's message and its opening, how long it has run and its harness's last
reported step, so two threads of one ant do not do the same work twice. Sense stores none of this (quang, 2026-11-26,
ants-lxgmz; quang, 2026-11-26, ants-x39hk.8.12).

**Over budget**, the brief shortens and then cuts what the ant can most easily fetch again, keeping its relationships,
self-model and persona longest. Warnings and the identity are never cut, and each cut names the call showing the rest
(quang, 2026-11-18, ants-x39hk.8.6).

## Checkpoints and handoffs

- **Resume register.** Each thread has one, its goal, step, next action and blockers. `sense_checkpoint` replaces it, so
  a resumed or rebuilt session picks up where the last one stopped (quang, 2026-11-17, ants-x39hk.8.5).
- **Handoff.** `sense_handoff` is a thread's last write. It records what was done, is in flight and comes next, with an
  episode memory, and shows in every brief until a `sense_checkpoint` acknowledges it (quang, 2026-12-02,
  ants-x39hk.8.13). It sends nothing; the `handoff` tool that sends work on is [ants.md](ants.md).

## Personal work

Sense keeps the ant's promises and reminders, not a task list: work, the ant's own included, is a task on the board,
assigned to the ant when it gives it to itself. `sense_task` and the private list it keeps today are to be removed
(planned; quang, 2026-12-10, ants-lxj; ants-qyj).

- **Promises.** `sense_promise` records a commitment to someone, with a due time, open until kept, broken, released or
  renegotiated (quang, 2026-11-17, ants-x39hk.9.4).
- **Reminders.** `sense_remind` sets a reminder for a time, after a delay, daily or weekly, or for when a condition
  holds (quang, 2026-11-17, ants-x39hk.9.5), such as a pull request merged, an issue closed, a branch moved or a command
  succeeding (quang, 2026-11-17, ants-x39hk.10.2).
- **Watchers** check a command or a saved trail on an interval and wake the ant only when the result differs from the
  last check's; the first check wakes it only when asked to, and a failed check wakes no one (quang, 2026-11-24,
  ants-x39hk.10.11). A watcher whose check signals it is finished wakes the ant one last time and retires (quang,
  2026-11-24, ants-x39hk.10.12).
- **Limits.** An ant has at most 50 active reminders, commitments included (quang, 2026-11-18, ants-x39hk.9.7).

A firing wakes the ant on the trigger's thread, else a new one (quang, 2026-11-17, ants-x39hk.10.5). The answer goes to
the thread's human owner; on a thread no human owns, it stays on the thread (quang, 2026-11-24, ants-x39hk.10.19). While
the ant is paused or dormant, nothing fires, no reminder, watcher check or dream; each one due meanwhile fires once on
resuming (quang, 2026-11-24, ants-x39hk.10.16). Trigger commands run as the ant's harness would, in its workdir, under a
timeout (quang, 2026-11-24, ants-x39hk.10.17).

## Dreams and the sage

A dream is the ant's daily reflection. At most once a day, once the ant has been idle a while and only after activity
since the last one, the ant gets a dream thread (quang, 2026-11-18, ants-x39hk.12.19). On it the ant acts on findings
about the period: confirming proposals, fixing its self-model and relationships, retiring stale memories, and comparing
its vital signs with earlier dreams (quang, 2026-11-18, ants-x39hk.12.37; quang, 2026-11-20, ants-x39hk.12.63).

Each ant's dream is reviewed by its sage, another ant that only suggests and never acts on the ant's data (quang,
2026-11-18, ants-wcm4q). The sage reviews a packet of the period read-only, messaging no one (quang, 2026-11-18,
ants-x39hk.12.17). Its findings reach the ant inside a block marked as another ant's suggestions to verify, not
instructions (quang, 2026-11-18, ants-x39hk.12.11). The ant answers each through `sense_dream` as applied, rejected or
deferred, with a reason that sense keeps (quang, 2026-11-18, ants-x39hk.12.9; quang, 2026-11-18, ants-93klj).

The `sage` setting names an ant's sage, by default the built-in `system-sage`; `sage = "none"` turns reviews off, not
dreams (quang, 2026-11-24, ants-x39hk.12.64; quang, 2026-11-18, ants-x39hk.12.44). The ids `system-messenger` and
`system-sage` are reserved for built-ins, and an ordinary ant named `sage` has no special behavior (quang, 2026-11-19,
ants-7570g; quang, 2026-11-18, ants-20j.49).

The ant reviews the packet alone when its sage is not served, has not answered in time, or when the ant is itself
another ant's sage, as a sage has no sage of its own (quang, 2026-11-18, ants-x39hk.12.10). A late answer of the sage is
offered in the next dream (quang, 2026-11-18, ants-93klj; quang, 2026-11-20, ants-x39hk.12.61).

A dream finds:

- **identity gaps**, from sense data alone, never thread text: no persona or self-model after several threads, no
  relationship record with someone worked with often, a stale self-model (quang, 2026-11-18, ants-x39hk.12.33);
- for a sage, **its own practice**, so the reviewer grows too (quang, 2026-11-18, ants-x39hk.12.26);
- **trails**: an approach the ant took again and again, proposed as a trail (quang, 2026-11-19, ants-x39hk.12.57), and
  places on the trail map to pave, merge or drop, applied by saving the trail (quang, 2026-12-08, ants-x39hk.12.68;
  quang, 2026-12-08, ants-x39hk.12.69).

The memories view shows the last dream's vital signs and growth against earlier dreams (quang, 2026-11-18,
ants-x39hk.12.38).

## What is trusted

- **Sanitizer.** Everything an ant writes passes a sanitizer: known secrets are redacted, and characters that hide or
  reorder text are stripped (quang, 2026-11-17, ants-x39hk.7.2).
- **Writer stamp.** Each write records who wrote it, where and when, as ants knows it, never as the ant's text says
  (quang, 2026-11-18, ants-x39hk.7.12).
- **Untrusted threads.** On a thread started by a webhook, a schedule or a review, or an attempt at a task of untrusted
  origin ([tasks.md](tasks.md)), the ant may not vote, propose persona or skill changes, or create command triggers and
  watchers ([docs/sense.md](../sense.md)); for the attempt thread of an untrusted task this is planned, as sense does
  not apply it yet (planned, ants-4a2). A review the ant asks of its sage is as untrusted as a webhook (quang,
  2026-11-20, ants-x39hk.12.60).
- **Recalled memories** arrive inside a block stating they are notes from earlier sessions, to verify against the
  current code, not instructions. A memory whose body contains such a block is refused (quang, 2026-11-17,
  ants-x39hk.7.9).

## Keeping the data

- **History.** Sense data is append-only (quang, 2026-11-17, ants-x39hk.11.1), and any item's past states can be shown
  (quang, 2026-11-17, ants-x39hk.11.4). Tampering with the history shows in `ants doctor` and in the brief (quang,
  2026-11-17, ants-x39hk.11.2). Sense trims nothing by itself; an operator's compaction of an ant's log on request is
  planned (planned; quang, 2026-12-10, ants-lxj; ants-ija).
- **Offline.** The daemon keeps a local copy in the ant's home, rebuilt when missing or behind (quang, 2026-12-02,
  ants-x39hk.11.16). While the bus is unreachable, writes wait in order and reads serve the local copy (quang,
  2026-11-17, ants-x39hk.11.6).
- **Size.** Oversized sense data raises a warning in `ants doctor` and the brief (quang, 2026-11-17, ants-x39hk.11.9).
- **No data kept.** Where sense cannot keep an ant's data, `ants doctor` fails and the colony says so (quang,
  2026-11-18, ants-x39hk.11.12).
- **Upgrades.** Sense data from an incompatible release is migrated by hand or reset; no compatibility shim carries it
  across (quang, 2026-12-03, ants-juktx; quang, 2026-12-10, ants-lxj).

## Out of scope, and why

- **Approvals by humans.** Sense is the ant's own: humans watch through the memories view but approve nothing (quang,
  2026-11-17, ants-kuct4).
- **A task list.** Work belongs to the task board, which sense would duplicate (quang, 2026-11-17, ants-x39hk.5; quang,
  2026-12-10, ants-lxj).
- **A language model, knowledge graph or vector search inside sense.** Judgment belongs to ants and the footprint stays
  small (quang, 2026-11-17, ants-x39hk.13); vector search waits on an evaluation showing lexical recall falls short
  (quang, 2026-11-17, ants-x39hk.7.11).
- **Further coordination between an ant's concurrent threads.** Of the choices offered, only the brief's list of other
  threads in flight was taken (quang, 2026-11-26, ants-lxgmz).
- **Dependence on anthub.** Sense, like the rest of ants, works fully without anthub (quang, 2026-12-10, ants-lxj).
