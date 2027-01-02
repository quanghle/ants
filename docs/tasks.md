# Tasks and boards

A board holds the tasks of one project. Each task is assigned to an ant, a team, a human or no one, and the daemons
start the ants' tasks by themselves, with no model and no message from anyone: as a task becomes due to an ant, its
daemon starts an attempt and wakes the ant on the task's thread. Every turn on that thread ends by declaring where the
task stands; a task waiting on something is watched by the daemon, which wakes the ant again once it happens. Nothing
is claimed, renewed or polled by a model: ants holds the state of the work, the model does the work, and whoever must
act next is told.

This document says what a task is, where it stands, how it starts, what a turn on it must do, what it can wait on,
how reviews, rulings and stalls reach someone, and the guards. The wire, the stores and the rights are in
[architecture.md](architecture/tasks.md#tasks) and [auth.md](auth.md#wire-acls-and-verification-invariants), every command
in [cli.md](cli.md#commands) (`ants task`, `ants board`), every setting in [config.md](config/tasks.md#starting-tasks). How
an ant works its tasks, and how a lead triages, is the skill
[contrib/skills/ants-tasks/SKILL.md](../contrib/skills/ants-tasks/SKILL.md), which stands in a project's
`AGENTS.md` for tracker, lease and pull request watching rules.

- [The model](#the-model) · [States](#states) · [Who may change what](#who-may-change-what) · [References](#references) ·
  [Starting tasks](#starting-tasks) · [Milestones](#milestones) · [The turn-end rule](#the-turn-end-rule) ·
  [Attempts](#attempts) · [Waits](#waits) · [Reviews and rulings](#reviews-and-rulings) · [Clocks, stalls and the
  lead's digest](#clocks-stalls-and-the-leads-digest) · [Tasks for a person](#tasks-for-a-person) · [Guards](#guards) ·
  [Where it shows](#where-it-shows) · [Limits](#limits)

## The model

- **Board** (`ants board create PREFIX --title TEXT --team TEAM`): the tasks of one project under a prefix (`sq`),
  belonging to a team whose lead triages it and answering to a human owner. It may carry a review policy, name the
  channel where the threads of its tasks start ([A board's channel](#a-boards-channel)), and be paused. Humans create
  and change boards.
- **Task:** an id under the board's prefix (`sq-1rm`), with up to three levels of dotted children (`sq-1rm.2`), a
  title, a body, an acceptance (what must hold for it to be done), a kind (`task`, `bug`, `review`, `decision`,
  `epic`), a priority from 0 (most urgent) to 4, an area (the kind of work, matched against ants' capabilities), an
  assignee, dependencies and links (a branch, a pull request, an issue elsewhere, or a labeled reference). Its
  `no_trail` flag, which only a human sets, at creation (`ants task create --no-trail`) or by an update
  (`ants task update ID --no-trail` or `--trail`),
  exempts its attempts from using a trail, as the colony's setting and the ant's own `trails` key may
  ([Attempts](#attempts)).
- **Dependencies:** `blocks` and `parent_child` (a dotted parent counts as one) gate readiness; `discovered_from` and
  `related` only inform. A change that would make a task wait on itself is refused, naming the cycle. A task's
  dependencies are given at creation and changed later: `ants task add-dependency ID ON [--kind blocks|related]` and
  `remove-dependency` (the same under `/task` in `ants chat`), the tool's `add_dependency` and `remove_dependency`
  (`task`, `on`, and `dependency` `blocks` or `related`), asked of the keeper as any other change of the task, so an
  ant changes its own tasks, a lead those of its board's team and a human any. `ON` may be on any board: the team
  needing work from another files a task on the other's board and blocks its own by it. A task shows what blocks it
  (`blocked by`) and, read from every board, what it `blocks` and what is `related by`, in `ants task show` (JSON
  `blocks`) and the tool's `show`. A blocker closing, on whichever board, makes its dependents ready and fires the
  `task` waits on it.
- **Ready:** a task is ready when it is open (or deferred to a time that came), no blocker is open or missing, no child
  is open, it is not in triage and not stalled. A closed blocker, done or failed, blocks nothing. Ready tasks come by
  priority, then age, then id, the same for every reader; `ants task why ID` (or the tool's `why`) names every reason
  one is not ready. Readiness is separate from dispatch: a ready task assigned to an ant with `dispatch = false`
  is named by `task why` and the lead's digest as held by that switch, even when the ant accepts messages.
- **The log:** every change of a task is an event in its log on the hub (KV `ants_tasks`), kept without expiry; a task
  is the fold of its events, so `ants task history ID` shows how it got where it is, oldest first. `--json` prints
  one `{seq, event}` object per line, with the stored stream sequence; a missing task fails. The independent CLI uses
  the same [public history route](api.md) as a human's HTTP client. No one writes the log directly:
  each change is asked of the task keeper in `ants-server serve`, which checks who asks, the dependencies, the state and the
  attempt before storing it. On an open server, without credentials, each daemon and CLI keeps the log itself through
  the same checks.
- **The queue** (KV `ants_task_queue`): what is due to each ant and team and what each ant holds, derived from the log
  alone by the keeper. A daemon reads the latest entry per key for its ant and nothing else, so a restart, a lost
  wake or a dead letter loses no task; old queue entries do not have to be scanned to find an attempt by thread.
  Transient lookup failures are retried without spending a delivery attempt, including an ordinary lead digest when
  only a fallback without the trail gate is up. A reminder with a current wait reads only its attempt's history; if
  that evidence is still unavailable transiently, the reminder waits rather than prompting stale work.

## States

| State | Meaning | Who acts next | What ends it |
|---|---|---|---|
| `open` | No attempt is live. Ready or not, as [the model](#the-model) says | The daemon of the assignee, or of a pool's ant, once ready | An attempt starts; a human or lead closes, defers or assigns it |
| `active` | An attempt is live and working on it | The ant, on the task's thread | The turn's declaration, or the daemon at the turn's end |
| `waiting` | The live attempt is parked on a wait | The ant's daemon, watching the wait | The wait fires, reaches its deadline or can no longer fire; the task is the ant's again |
| `stalled` | Nothing moves it: the clock ran out, the ant declared nothing twice, a cap cut the turn, or three attempts missed | The board's lead, then up the team forest, then the owner | The lead or a human assigns or reopens it |
| `deferred` | Left until a time | No one | The time comes (it is ready again), or `ants task undefer` |
| `done` / `failed` | Closed, with a reason | No one | `ants task reopen` |

The queue says the same from the holder's side: an entry is `ready` (due to the ant or human assigned), `pool` (due to
the ants of a team), `wait_fired` (due again to the attempt's ant), `running` or `parked` (held by the attempt's ant).

## Who may change what

- **A human** changes any task, and alone creates, changes, pauses and resumes boards.
- **The lead** of a board's team, or of a team above it, changes any task of the board: assigning it to anyone (an
  ant, a team, a human or the pool), taking it out of triage or out of `stalled`.
- **An ant** changes its own tasks (assigned to it or created by it), creates tasks unassigned, for itself or as a
  request to another ant, and children only under a task of its own; it assigns to no team or human. The ant a request
  is assigned to may release it, with a reason, to the requester's lead (for a human's request, back to the pool).
- **Attempts** are the daemon's: only the attempt's ant starts and changes it (its branch, its waits); a lead may also
  end it as lost. Only the named person, a lead of the board, the board's owner or an admin from a device carrying
  the admin role can supply missing input to an `input` wait; an admin's proof is refused when the keeper's
  credentials do not grant the revocation reads, or it has no bus account (version 9 grants the standalone keeper
  those reads; [admin proofs](auth.md#admin-proofs-on-task-waits)).
- **The board's owner** answers a `person` or `input` wait at any task of the board, whoever it names
  ([what ends a person wait](#what-ends-a-person-wait), [supplying missing input](#supplying-missing-input)). The
  task's log records who answered for whom, and the person named still answers their own wait.
- **A decision** assigned to an ant or a human is closed only by that assignee or a human.
- **A webhook** naming a board only creates tasks there, always of untrusted origin
  ([webhooks.md](webhooks.md#tasks-on-a-board)).

Refusals come back as sentences saying what to do (`not_allowed` naming the rule, `cycle` naming the path,
`board_paused`, `stale` for a change under an attempt that ended).

### Milestones in the log

The keeper takes milestone and focus changes from a board's lead or a human only, each for the boards it acts for
([design §3.2](design/milestones.md)): creating, inviting and activating, freezing and completing for the board that
owns the milestone; accepting, declining, leaving, targets, scope, blockers, exceptions, carryovers, candidates and
removals for each board's own tasks. Milestones and the boards' focus live in the task log beside the tasks, one key
per milestone (`_m.id.<id>`) and one for every board's focus (`_m.focus`), every record kept, so one log, one
sequence and one check order every change of tasks, milestones and focus. A change that leaves other keys to change
(an activation focusing the boards that focus on none, a completion or a board leaving clearing the focus, a carryover
arriving in its milestone, the revert or disable tasks a removal asks for) records them as pending in its own record;
the keeper makes each once, checked first, then records them settled, before it answers and before it decides
anything else, so a keeper stopped between two writes leaves nothing half made and a repeated request is answered as
first. A removal applies only while its preview digest still matches. `ants milestone` and `/milestone` in `ants chat`
ask for these changes, `ants task create|update --milestone` adds a task to a scope, and `ants task why` names the
focus hold the keeper reads for a task ([cli.md](cli.md)); an ant asks the same through its `milestone` tool and the
`task` tool's `create` (`milestone`), `why` and `close` (`duplicate_of`)
([mcp-tools.md](architecture/mcp-tools.md)).

Closing a task as a duplicate (`duplicate_of`) is planned whole before anything is stored: the original is the task
the named one leads to past any chain of duplicates; each task blocked by the duplicate is blocked by the original
instead, and each open parent of the duplicate is blocked by the original; in the duplicate's milestone the original
takes its place (already in the scope, it takes the blocker mark; on a board taking part, it joins), or else the
duplicate leaves the milestone by the removal rules, under a removal preview's digest (`ants task close ID
--duplicate-of ORIGINAL --preview-digest DIGEST`). A move that would close a cycle,
break a task's bounds, or a milestone change the closer may not make refuses the close, and nothing changes. The close
stores the moves as pending (`pending_duplicate`); the keeper makes each once, as for a milestone's pending changes,
then records `duplicate_settled` on the duplicate, with any move the log refused by then recorded as skipped. A change
of the original or of a dependent stored while the close is decided makes the keeper decide it again.

A task a milestone removed stays watched for the rest of that milestone, `complete` included
([design §6.4](design/milestones.md)). A pull request linked to it before the milestone completed joins the removal's
watch: its record keeps the watch waiting on the task, and the keeper records it on the milestone, then clears it on
the task with a keeper note, before it answers anything else; one linked once the milestone completed joins none. The
keeper follows every watched pull request on the colony's forge, and a landing from the task's own link: a new head or
a re-arm makes a resolved disarm to do again, a close ends nothing (a closed pull request may be reopened), and a late
landing voids the board's candidate before completion, or is shown as a warning of the complete milestone after it:
the keeper's milestone detail read returns it, with its board's lead's decision once made, `ants milestone show`
lists it under the milestone, and the milestone's pane in `ants chat` shows it as a `late merge` row, followed by the
lead's decision once made. Each reopened disarm and each late landing is told once to the lead of the removed
task's board (its owner with no lead), on the board's notice thread.

#### Milestones end to end

`ANTS_REQUIRE_TOOLS=1 cargo test -p ants-node --test e2e -- a_shared_milestone` (about two and a half minutes, needs
`nats-server`) runs milestones in a throwaway colony (`crates/ants-node/tests/e2e/milestones.rs`). The colony has boards
`ants`, `hub` and `web`, a lead and a worker ant on each, `ants signer`, `ants-server serve` (the task keeper) and stub harnesses. It has no forge and no
remote, so nothing is tagged, published or deployed. A human uses `ants milestone` and `ants task`; the leads use the
`milestone` tool. The scenario checks the following:

- With no focus, tasks start by priority.
- A single-board milestone without a release version runs to completion.
- A shared milestone has three boards, each with its own release version.
- One invitation is declined and another left.
- A lead of another board is refused a change to the scope and an activation, and a dependency cycle is refused.
- An activation meets a board focused elsewhere: that board keeps its focus and the shared milestone is pending there.
- A P0 task starts first, and a fired wait outside the milestone is taken up during the focus.
- Bugs in the backlog and another milestone start at their usual ranks even with both settings off; other tasks there
  are held until their board turns backlog or spillover on.
- A prerequisite reached through two blockers starts once, ahead of a higher-priority backlog task.
- A task waiting on a person is carried over with its attempt and wait unchanged.
- After the signer, HTTP service (task keeper) and a daemon restart, the CLI and the tool read the same milestone as before.
- The freeze holds a feature until an exception, but not a bug in any milestone or none.
- Each board's candidate is recorded, verified and signed off, and completion clears every focus.
- The counts are exact, and every task is started exactly once.

With `ANTS_E2E_MILESTONE_EVIDENCE=DIR` set, the scenario writes what the CLI and the tool read, and every start, to
`DIR` for comparison with the web client's fixtures in `crates/ants-proto/tests/fixtures/milestones`.

Tests nearer the keeper cover the rest:

- `crates/ants-daemon/src/tasks/keeper/tests/` covers concurrent activations, removals across work states with their
  digests, approvals after the freeze, voided candidates, late merges and disarms, duplicates, the start policy, and
  replay through `ants-client`.
- `crates/ants-proto/src/tasks/milestone/policy/tests.rs` covers the dispatch order, including reviews that follow
  their task and reviews of attempts made before the freeze.
- `crates/ants-operator/src/tui/milestones/parity.rs` covers `ants chat`.

Every member of a colony reads every board, so the colony has no restricted task to test.

## References

Keep a design doc, specification or other resource on a task by its label and HTTPS URL, independently of the task
body and any attempt. The usual task write rights apply. Add and remove references from the CLI or with the same
commands under `/task` in `ants chat`:

```sh
ants task add-reference sq-1rm 'Design draft' 'https://docs.example.com/design'
ants task remove-reference sq-1rm 'https://docs.example.com/design'
```

In the ant's `task` tool, use `add_reference` with `task`, `label` and `url`, and `remove_reference` with `task` and
`url`. The task detail (`ants task show`, the board's `Enter` in chat, or MCP `task show`) lists each current reference.
`ants task history` records additions and removals with their actors. Removal matches the exact URL; adding the same URL
twice is refused. With no reference of that URL, removal takes the task's pull request link of it instead, unless the
link records a merge: a pull request linked by mistake, such as a URL of a wrong account or repository, which a wait on
review otherwise refuses as a pull request the forge does not know. Labels and URLs are single-line fields of up to 500
characters each, within the task's 32-link limit. A reference does not change file access or lifetime, and Ants neither
stores nor fetches the linked content. Use a URL reachable by its intended readers; do not put credentials in the task
log.

## Starting tasks

Each ant's daemon follows the queue's keys of its ant and of the teams it is under, as a signal only, and on each
change reads them again. It starts an attempt when a slot is free and something is due:

1. **A fired wait** first, taking a harness beside the task being built, within `max_harnesses`.
2. **A review** assigned to the ant, likewise beside it.
3. **A new task**, while fewer than `max_building` attempts (default 1) are `running` and fewer than
   `max_parked_on_review` (default 3) are parked on reviews: the entry due first, `ready` for the ant, or `pool` of one
   of its teams whose area one of its `capabilities` names (trimmed, ASCII case ignored). A pool task with no area is
   pulled by no one; the lead's digest names it while members are idle. With `max_held` set, a new task also needs the
   ant to hold fewer tasks than it: every task of its not closed, running or parked on any wait (a pull request
   included, until it merges), but reviews. At the cap, a ready task assigned to that ant still starts when one of its
   parked tasks waits on it; every other parked task keeps counting, and no priority or pool task passes the cap.
   The board and the lead's digest do not call the ant at its cap while such a task is due.

A parked task frees its slot of `max_building`, not its place under `max_held`. Of two daemons pulling one pool task, the keeper takes the first `attempt_started` and
refuses the other, whose daemon takes its next entry. A start no keeper answered in time may still have been stored:
the daemon starts nothing more of that task until the task's log shows the `attempt_started` its request stored, when
it wakes the ant once on that attempt's thread, or until the keeper, asked the same request again, stores or answers
it once, or answers it expired with no record of it, when the task starts afresh. Under a board's focus ([milestones](design/milestones.md)) the
queue holds only what the focus lets start, ranked as it ranks it; each start names the policy's sequence of the entry
it was taken from (`focus_seq`), and the keeper checks it against the log as it stands: a task the focus holds is
refused (`milestone_held`), an entry read before a change that could move the task's rank or hold is refused
(`queue_stale`), and either refusal writes the task's entry again, so the daemon takes its next entry. The leads'
stall of a task with no live attempt is checked the same way, so a held task is never stalled or escalated, and its
clocks start afresh once the hold lifts. Nothing starts for an ant that is paused or set `dispatch = false`, nor on a paused board. A rate limit also blocks dispatch.
During an outage, dispatch follows the [fallback rules for messages](config/harnesses.md#fallbacks). A fallback up, not passed over, takes
a task as the own harness would: the attempt starts and its turns run on the fallback, one that enforces the trail gate
taking any task, one that does not only an attempt needing no trail (the task waits for the own harness or a fallback
that does). Its pool tasks stay open to the other ants, and what is due to it starts once the hold ends (the daemon looks again every minute
while something waits on a hold).

The start is a wake from `ants` ([wake requests](architecture/providers.md#wake-requests)) on the task's thread for the ant, a
new thread on its first attempt, with a fresh turn budget, counted in the ant's hourly wake cap. It says why the task
is due, gives its id, priority and title, the branch an earlier attempt left and whether that branch holds commits its
remote lacks, the attempt's trail rule and the turn-end rule. The `task` tool's `show` gives the body and acceptance.
After loading the task, MCP `show` allows three seconds in total for cross-board dependents and open questions.
A failed or timed-out read appears as `not read` alongside the available details.
The first prompt of every session of an ant with something in its queue also carries the work note: the task in hand
on the thread with its attempt's trail rule, up to 8 more of what the ant holds or has due, and the turn-end rule.

The trail rule ([Attempts](#attempts)), as it applies to the attempt:

- **Required:** inspect the task and look for a saved trail with `find_trails`. Start a match or an inline script with
  `run_trail` before development, or `run_trail(goal: …)` for the trail map to choose where to start
  ([trails.md](trails.md#goal-starts)). File edits, shell commands and other development tools stay blocked until a run from
  the attempt's thread is linked, however small the work: a saved trail, an inline script or a goal run. An ant has no
  skip of its own; only a human exempts work (the exemptions below).
- **Required, of untrusted origin:** only saved trails may run, as untrusted runs. When none serves, record the
  reason with `task(action: "no_trail", reason: "...")`, the one skip an ant keeps. The attempt marks it untrusted.
- **Exempt:** one line naming what exempts it: the task's `no_trail` flag, the colony's settings or the ant's config.
  A decision's wake says nothing of trails.

A fired wait's wake repeats the rule only while the gate is blocked. Inspection, read-only discovery, trail lookup
and creation, and task-control calls remain available while blocked. Attachments that need to be written to disk must
wait; inline attachment reads remain available.

Required attempts need a harness that enforces the gate even for auto-approved tools: protocol `copilot-sdk` or
`claude`, native `codex` on Unix, or an ACP harness with a `gate` variant such as the built-in `claude`
([config.md](config/harnesses.md#trail-gated-attempts)). If the selected harness or fallback cannot enforce it, the daemon marks
the attempt stalled with the reason and what to change rather than prompting it. Use a supported harness or reassign
the task, then take up the stalled task again.

### A board's channel

A board may name a channel (`ants board create|set --channel CHANNEL`, cleared by `ants board set --no-channel`), which
a human sets, changes or clears at any time. The channel has to exist; naming it adds the ants under the board's team
that are not members yet. A task's thread started while its board names a channel that exists starts in that channel:

1. When the ant is no member, its daemon asks the channel manager (`ants channel serve`) to add it, on
   `ants.chanadm.<channel>.<ant>`. The manager adds it only when the task's board names that channel and the ant holds
   or may start an attempt at the task, and announces the change in the channel as any other.
2. The keeper records the attempt with the channel (`attempt_started` `channel`), refusing a new thread in a channel
   other than the one the board names as it reads the board then.
3. The daemon posts, as the ant, the thread's top-level post, `Working on ID: TITLE`, marked as the task's
   (`ChannelPost.task`) and mentioning nobody, so it wakes no one.
4. The start wake follows on that thread.

The task records the channel of each of its threads (`TaskThread.channel`, from `attempt_started`), and a thread keeps
it whatever the board names later, its session and worktree with it: a channel set or changed applies to the threads
started after. The answers of the ant's turns on its wakes from `ants` (the start, reminders, fired waits) are posted
on the channel thread. A forge notice from `keeper` follows the same route while the task attempt is live, whether it
starts a turn or joins a running prompt; a notice joining a task wake takes the final answer, and the wake posts no
duplicate. The prompt tells the ant that the answer goes to the channel, where @mentions wake or notify channel members
as any post's do. Outside a live task's channel thread, a forge notice's answer goes to its recorded human owner, or
stays on the thread with no reply when it has none; it never goes to `keeper`. A human's or a webhook's post mentioning
nobody on a task's channel thread prompts the ant that started it, while a member, rather than the messenger's triage;
a post mentioning someone works as on any thread.

When the channel does not exist, or the manager refuses or does not answer, the thread is an ordinary one, the ant's
own, and the wake and a note on the task say why (`The thread of ID is an ordinary one, not in #CHANNEL, which board
PREFIX names: …`). `ants doctor` warns of a board naming a channel that does not exist.

## Milestones

A milestone is a planning goal of one board or several: a versioned release, a migration or an initiative. A board
plans several, focuses on at most one, and its daemons start that milestone's work first, so ants build toward one
goal without a human ordering each task. The rules are in the [spec](spec/tasks.md#milestones), the stores and rights
in [Milestones in the log](#milestones-in-the-log) and the [design](design/milestones.md); this section says how to run
one. Every change below is `ants milestone` ([cli.md](cli.md#commands)), `/milestone` in `ants chat`, or an ant's
`milestone` tool ([mcp-tools.md](architecture/mcp-tools.md)), and is made by one who acts for the board: its lead, a
lead above it, or a human.

- **Create and take part.** `ants milestone create NAME --board BOARD [--release-version VERSION]` makes a milestone
  owned by BOARD, which takes part at once. A name alone makes an initiative, which goes from planning to active and
  complete; a release version makes it a release, which also goes through feature freeze and release candidate. The
  owner invites other boards (`invite`); each accepts with its own release version or none (`accept MILESTONE BOARD
  [--release-version VERSION]`), or declines. The release version is each board's, distinct from the others' and from
  `ants --version`.
- **Scope.** `ants task create|update --milestone MILESTONE` or `milestone scope-add MILESTONE TASK... [--blocker]`
  scopes a task of the board acted for; a task is in one milestone at most and stays on its home board. A blocker is
  a must-have: it and its open prerequisites, on any board, start first. Scope set before the first `activate` is the
  original commitment, kept apart from what is added, removed or carried over later.
- **Focus.** `activate` focuses every participating board that focuses on none. A board already focused on another
  milestone keeps that focus and shows the new one `pending (focused on ID)` until its lead switches (`milestone focus
  BOARD MILESTONE --reason WHY`) or declines: the focus never changes silently, and switching leaves the old milestone
  active on its other boards, its work under way untouched. `milestone policy BOARD --spillover on|off --backlog on|off`
  says whether a focused board also starts non-bug tasks of other milestones and of none; both are off until turned on.
  Bugs pass focus in either place at their usual rank even with both off.
- **Freeze and exceptions.** `freeze MILESTONE --reason WHY` narrows new non-bug starts to the milestone's scoped
  work with an exception (`exception grant MILESTONE TASK --reason WHY`, `revoke` to take it back), on every board,
  focused on it or not. Bugs in any milestone or none still start at their usual ranks; reviews of the milestone's
  tasks, P0 work, fired waits and attempts under way go on.
- **Candidates.** On each board with a release version, `candidate record MILESTONE BOARD VERSION COMMIT`, then
  `candidate verify … --task TASK...` naming the work the candidate holds, then `candidate sign-off`. A newer
  candidate voids the verification and sign-off of the old; a board with no release version records none (the keeper
  refuses: `board BOARD names no release version`).
- **Removal.** `remove MILESTONE TASK... --preview` prints what removing does, the evidence on each board's target
  (landed, contained, verified in the candidate, each shown apart) and a digest; the removal names that digest with
  its terms (`--reason`, `--approve BOARD` after the freeze, `--action scope-only|revert|disable-feature`,
  `--request-exclusion`, `--void-candidate`). It changes the plan only: nothing reverts by itself, and none of the
  evidence shows code left out of a release.
- **Carryover and completion.** `complete` is refused while a scoped task is open; `carryover MILESTONE TASK... --to
  MILESTONE | --backlog --reason WHY` moves unfinished work forward, marking none done. Completion then needs every
  board ready: its blockers done and, with a release version, its current candidate verified and signed off. A
  carryover or removal recorded on a board after its candidate voids that candidate's readiness until another is
  recorded, verified and signed off, so on a board with a release version settle the scope first. Completion leaves
  the boards focused on the milestone focused on none; each lead focuses its board again.

### What starts under a focus

Fired waits, attempts under way, review slots, the trail rule and every capacity limit hold unchanged; within a rank,
tasks come by priority, then age, then id. `ants task why ID` (the tool's `why`) prints the rank of a task due
(`due: …`) or the hold keeping it back (`held: …`), from the keeper:

| Task | Active focus | Feature freeze or candidate | `why` says |
| ---- | ------------ | --------------------------- | ---------- |
| P0 | first among new tasks | the same | `due: priority 0 first` |
| A blocker of the focus, or an open prerequisite of one on any board | next | only a bug or an exception | `due: a blocker of the focus, or its prerequisite`; `held: frozen: …` |
| Another task in the focus's scope | next | only a bug or an exception | `due: in the focus's scope`; `held: frozen: milestone M (NAME) is in feature_freeze` |
| A task of another milestone (spillover) | bugs always; other tasks need spillover on and permission under their own milestone | bugs only | `due: spillover from another milestone`; `held: spillover off: board B focuses on M (NAME), and the task is in M2` |
| A task in no milestone (backlog) | bugs always; other tasks need backlog on | bugs only | `due: backlog, in no milestone`; `held: backlog off: …` |
| Anything, on a board with no focus | as without milestones | — | `due: the board focuses on none` |

A held task is not yet due: its clocks do not run, it never stalls or climbs to a lead, and they start afresh once the
hold lifts. An ant idle beside held work is explained by `why` on the held tasks. Bugs keep their priority and scope;
dependencies, deferrals, triage, access and capacity still apply. A bug never has a focus hold, even when another
obstacle keeps it from being ready. Reviews still follow their task: a post-freeze start of an outside bug grants its
review no exception.

### Conflicts, refusals and recovery

- **Two milestones, one board.** The board keeps its focus, and the other shows `pending` on it ([above](#milestones)).
- **Cycles.** A dependency that would close a cycle, across boards too, is refused naming the path (`a dependency
  cycle: ants-ebl -> hub-shk -> ants-ebl: …`).
- **Rights.** A change by one who does not act for the board is refused, naming the rule; the CLI's changes need a
  human's credentials, and an ant's `milestone` tool acts only for the boards its ant leads.
- **A stale removal.** When anything the preview showed changes before the removal applies, it is refused with the
  reasons and the new preview: on a terminal the CLI asks whether to remove under the new digest, else it fails
  printing it; the tool says to call `removal_preview` again.
- **After the freeze.** A removal or carryover needs `--approve BOARD`, and on a board with a pinned candidate a
  `--void-candidate BOARD=VERSION@COMMIT` naming it, or it is refused and nothing changes.
- **Recovery.** Every change is kept in the task log without expiry. A keeper stopped between the writes of one
  change finishes them before it answers anything else, a repeated request is answered as the first, and a keeper
  restarted reads the same milestones, focus and history back. A daemon's start read before a focus change is refused
  (`queue_stale`, `milestone_held`) and the daemon takes its next entry.

### Releases stay separate

Setting a release version, recording, verifying or signing off a candidate, and completing a milestone record the
plan and nothing else: no action of `ants milestone`, `/milestone` or the `milestone` tool tags, builds, publishes or
deploys a release. Publishing each release stays its project's own act, before or after the milestone completes.

### Rollout

- **Nothing changes until a focus.** A board with no active milestone starts its work as before; creating or planning
  milestones holds nothing.
- **Permissions.** The milestone reads (`ants milestone list`, `show`, `remove --preview`, the keeper's line of `ants
  task why`, the Milestones view of `ants chat` and the tool's `list`, `show` and `removal_preview`) go on the keeper's
  read subjects `ants.taskread.*` ([auth.md](auth.md#wire-acls-and-verification-invariants)), rights of permissions
  version 5, which v0.16.0 and earlier releases lack. Moving from version 4 takes `ants auth push` first (the new
  `ants.kv` export and import), then every credential renewed or reissued into staged files installed with the new
  release's clients, `ants-server serve` or `ants-server keeper`, whose keeper answers the reads, among them, then `ants init` with a human's
  current credentials ([Credentials across upgrades](auth.md#credentials-across-upgrades)). Credentials without
  these rights read nothing: `ants milestone` fails naming `ants renew`, `ants task why` prints no keeper line, the
  tool's `why` says `focus hold: not read`, and the Milestones view of `ants chat` stays out of the nav.
- **Who may act.** No new role: a board's lead or a human acts for it; an ant's milestone reads pass before its
  attempt's trail, its changes do not, and on an untrusted thread only the reads are allowed.

### Example: one milestone across ants, hub and web

Three boards, ants, hub and web; a human runs the commands, acting for each board, and the ids are those the
commands print. This is the test `cmd::milestone::tests::example` of `crates/ants`, run through a real keeper.

board web already focuses on a named initiative with no release version:

```sh
ants milestone create 'Messages first' --board web                  # ms-3ok
ants task create 'Inbox view' --board web --milestone ms-3ok
ants milestone activate ms-3ok
```

board ants creates the shared milestone with its release version 0.9.0; hub takes part with 1.4.0, and web with
none, as its part ships in no versioned release:

```sh
ants milestone create 'Sign-up on the host' --board ants --release-version 0.9.0    # ms-0oz
ants milestone invite ms-0oz hub
ants milestone invite ms-0oz web
ants milestone accept ms-0oz hub --release-version 1.4.0
ants milestone accept ms-0oz web
ants milestone create 'Sign-up, part two' --board web               # ms-j4f, planned
ants task create 'Publish the accounts records' --board ants --milestone ms-0oz    # ants-ebl
ants task create 'Old sign-up flag' --board ants --milestone ms-0oz                # ants-7ps
ants task create 'Pair a terminal over HTTPS' --board hub --blocked-by ants-ebl    # hub-shk
ants milestone scope-add ms-0oz hub-shk --blocker --reason must-have
ants task create 'Sign-up page' --board web --milestone ms-0oz                     # web-9q5
ants task create 'Sign-up form rejects plus' --board web --kind bug --milestone ms-0oz   # web-n8i
ants task create 'Sign-up emails' --board web --milestone ms-0oz                   # web-p2v
ants task create 'Tidy the logs' --board ants                                      # ants-x8h, no milestone
ants task add-dependency ants-ebl hub-shk
# refused: a dependency cycle: ants-ebl -> hub-shk -> ants-ebl: …
```

Activating focuses ants and hub; web keeps its focus and shows the milestone pending:

```console
$ ants milestone activate ms-0oz
milestone ms-0oz changed (record 26)
$ ants milestone list
focus:
  ants: ms-0oz (Sign-up on the host), spillover off, backlog off
  hub: ms-0oz (Sign-up on the host), spillover off, backlog off
  web: ms-3ok (Messages first), spillover off, backlog off
ms-0oz [active] Sign-up on the host (owner board ants, release path)
  overall: not ready (boards ants, hub); 0 of 6 done, 6 open
  ants: accepted, release 0.9.0, focused; 0 of 2 done, 2 open; not ready: no candidate recorded
  hub: accepted, release 1.4.0, focused; 0 of 1 done, 1 open; not ready: 1 blocker(s) open; no candidate recorded
  web: accepted, pending (focused on ms-3ok); 0 of 3 done, 3 open; ready
…
```

Each held task says why, and ants's task blocking hub's must-have ranks first:

```console
$ ants task why ants-x8h
ants-x8h is ready
  held: backlog off: board ants focuses on ms-0oz (Sign-up on the host), and the task is in no milestone
$ ants task why web-9q5
web-9q5 is ready
  held: spillover off: board web focuses on ms-3ok (Messages first), and the task is in ms-0oz
$ ants task why hub-shk
hub-shk is not ready:
  ants-ebl blocks it (open)
$ ants task why ants-ebl
ants-ebl is ready
  due: a blocker of the focus, or its prerequisite
```

`ants milestone policy ants --spillover off --backlog on` lets ants start its backlog beside the focus. web's lead
switches; "Messages first" stays active, unfocused on web, its task waiting (`held: spillover off`):

```sh
ants milestone focus web ms-0oz --reason 'sign-up first'
```

At feature freeze web's bug starts, its features wait, and one gets an exception:

```console
$ ants milestone freeze ms-0oz --reason 'code complete'
milestone ms-0oz changed (record 31)
$ ants task why web-p2v
web-p2v is ready
  held: frozen: milestone ms-0oz (Sign-up on the host) is in feature_freeze
$ ants task why web-n8i
web-n8i is ready
  due: in the focus's scope
$ ants milestone exception grant ms-0oz web-9q5 --reason 'the copy only'
milestone ms-0oz changed (record 32)
```

ants's "Old sign-up flag" has a merged pull request. The preview warns that its code may still ship and that nothing
shows it left out; ants's lead removes it from the scope only, approving for the frozen board:

```sh
ants milestone remove ms-0oz ants-7ps --preview          # needs an approval; choices: scope-only, revert, …
ants milestone remove ms-0oz ants-7ps --reason 'ships dark' --action scope-only --approve ants \
  --preview-digest sha256:…
```

As the work lands, ants and hub each record, verify and sign off their candidate; web, with no release version,
records none:

```sh
ants milestone candidate record ms-0oz ants 0.9.0 COMMIT
ants milestone candidate verify ms-0oz ants 0.9.0 COMMIT --task ants-ebl
ants milestone candidate sign-off ms-0oz ants 0.9.0 COMMIT
ants milestone candidate record ms-0oz hub 1.4.0 COMMIT   # then verify --task hub-shk and sign-off
```

"Sign-up emails" is still open, so completion is refused until web carries it to the planned "Sign-up, part two",
its history kept and nothing marked done. Then the milestone completes, and web focuses on its initiative again:

```console
$ ants milestone complete ms-0oz
Error: invalid request: task web-p2v is open in the scope: carry it over or remove it first; correct it and ask again
$ ants milestone carryover ms-0oz web-p2v --to ms-j4f --reason 'after launch' --approve web
milestone ms-0oz changed (record 45)
$ ants milestone complete ms-0oz
milestone ms-0oz changed (record 48)
$ ants milestone show ms-0oz --all
ms-0oz [complete] Sign-up on the host (owner board ants, release path, frozen …)
  as of … (record 48), every task
  overall: ready; 4 of 6 done, 0 open
  scope: 6 committed at activation, 0 added after; 4 done (4 of the original), 0 failed, 0 open
  left the scope: 1 removed and 1 carried over of the original, 0 removed and 0 carried over of those added
…
$ ants milestone focus web ms-3ok --reason 'back to messages'
the focus of board web changed (record 51)
```

A keeper restarted then shows the same milestone. Publishing ants 0.9.0 and hub 1.4.0, and deploying web, stay
each project's own release steps.

## The turn-end rule

A turn on a thread holding a live attempt ends by declaring where the task stands, with one of three tools:

- **`task_done`**: done, or failed (`resolution: failed`), with the reason: what was done and where. Done is refused
  on a required attempt without a linked run or a previously recorded skip ([Attempts](#attempts)). When the
  attempt's trail was a script of the ant's own that worked and is not saved, the answer suggests saving it with
  `save_trail` ([trails.md](trails.md#starting-a-run)). Done on a task whose result is a pull request that has not
  landed closes nothing: it becomes a `task_wait` on that pull request as the result, and the answer says so
  ([A pull request as the task's result](#waits)).
- **`task_wait`**: parked on something named, until a deadline ([Waits](#waits)). The slot is free meanwhile.
- **`task_release`**: this ant cannot or should not finish it, with the reason. A request goes back to the
  requester's lead, anything else to the board's pool, unless `to` names someone the ant may choose.

Each acts on the task whose attempt works on the calling thread, or on another the ant holds when `task` names it.
A transient failure reading the held tasks is retried once; if it still cannot be read, the tool returns the error
rather than reporting no task or changing an existing wait. `complete` declares nothing: it ends a turn without a
reply, not a task. A `command` wait must be set on the attempt's thread. A turn ending otherwise is decided by the
daemon:

- **Background commands still running** (a build, a test run started in the background): the daemon parks the task on
  them itself, a wait of kind `command`, and wakes the ant once they end. Declaring that wait with `task_wait` is
  better: it is watched the same way, and says what the turn waits on.
- **Nothing running:** the daemon prompts the ant once more on the thread, noting it in the task's log, so the one
  reminder outlasts a restart; a second such turn marks the task `stalled`, which the board's lead hears in its next
  digest. The reminder says `complete` is not a task declaration: use `task_done`, `task_wait` or `task_release`.
  A reminder is a notice for the same attempt, not a fresh dead letter; a transient slow lookup is retried without
  sending a second reminder or stalling for a failed read.
- **Cut by a turn, token or spend cap:** stalled at once (`the turn was cut: …`).
- **Steered or cancelled:** nothing; the next turn's end decides.

A turn on a task whose wait is armed needs no declaration: the task stays parked, unless the turn declares otherwise
(`task_wait` then replaces the wait, [Waits](#waits)). When a review wait fires, its wake takes over, for an hour
from the firing, from a turn that ends without declaring and began before the wake was sent, or while it is not sent
yet. The review wake's own turn, a message joining it included, any turn begun after it, and any turn ending after that
hour must declare where the task stands. A wait of kind `command`, declared or set by the daemon, is watched from
the end of the turn that left the commands running. The wait fires when the watched processes exit. On Unix the watch
follows descendants it can attribute to the selected commands, even after a launcher exits. A Claude Code timeout
notice can arrive while those processes still run. The notice reaches the thread and the wait stays armed. If the
harness stops first (a restart, an eviction, or memory pressure), the wait fails (`cannot_fire`). This also applies
when the harness stops before the daemon handles the turn's end and a new harness has already started on the thread.
The harness's notice that the commands ended never fires the wait nor resumes the attempt: the pool's wake does,
recorded and recovered like any other task wake ([Waits](#waits)), even when the notice is lost or held up. A notice
delivered after that wake takes the turn the harness already ran, prompting no new one, and its end is not counted as
a turn ending with nothing declared.

## Attempts

An attempt is the daemon's record of an ant's work on a task, stored at its start and its end. Its fence is the
stream sequence of its start; every change made under it names that fence, and the keeper refuses a change naming an
attempt no longer live, so a lost attempt's late writes change nothing (the tools say "the attempt … has ended
meanwhile; nothing to retry").

- **Live** while the daemon that started it is live and holds its prompt, a background command of its session, or an
  armed wait for it.
- **Lost** when its daemon or its session is gone: a message dead-lettered, a session past its context window or
  reaching no ants tools even when new, or, as a daemon starts, a running attempt it holds whose daemon was gone. The
  task returns to `open` with its assignee kept, and the dispatcher starts it again on the same thread. An attempt parked on background commands has its wait failed
  instead (`cannot_fire`), the ant woken saying so; one parked on anything else keeps its wait. A wake of an attempt
  whose turn passed, handed again to the daemon after a stopped one, is acked without prompting the ant: one of an
  attempt no longer live, such as the start wake of the attempt that daemon held, ended lost as the daemon after it
  starts (such wakes wait for that), or one the ant already acted on, such as a start wake once it set a wait, or the
  wake of a wait it set again since.
  The replacement starts with no linked trail. Let a turn that was running under the lost attempt finish; `run_trail`
  from a fresh turn on the same thread links to the replacement and opens its gate. The task's start wake names the
  replacement fence; an ordinary message binds to it once the latest queue entry shows it.
- **Interrupted** when its daemon's orderly stop cut it: a stop (`SIGTERM`, Ctrl-C, a service restart), a binary
  upgrade, a config reload's drain past its grace, or the ant moved or leaving the machine. As its first stop begins,
  taking no more messages and beside the prompts in flight finishing (a second stop cuts them at once and gives the
  note 2 s more), a daemon leaves a stop note under the ant's own keys of `ants_attempts`, so a
  `SIGKILL` past the service manager's stop timeout still leaves it. The note names the live attempts the machine
  started by their fences, so no clocks are compared and a note left before a later crash names no newer attempt; nor
  does it name an attempt a crashed run left that the stopping daemon has not taken over yet, whose crash still counts. The
  daemon after reads it as it starts, retrying an unread note rather than treating it as absent. It ends as interrupted
  the running attempts it names and deletes it only after their lookups and changes settle; a failed change keeps the
  note for the next daemon. If the stopping daemon still heartbeats, the named attempts are retried until it exits.
  A named fence missing from the queue is recovered from its start in the task log; when its start cannot yet be
  found, the note stays and the lookup is retried. If a known takeover fence loses its queue row after it was seen,
  its evidence and retry stay until the task log confirms absence or a replacement, or the row returns. A takeover
  never adopts a replacement its own dispatcher started on the same thread, including a start still
  awaiting the keeper: the task log matches its task, thread and request. A stale Ready row whose history could not
  be read does not make a later restored Running fence stoppable while its takeover still has no known fence.
  A failed loss write leaves a crashed attempt unsettled, so an orderly replacement stop
  does not claim it; the next daemon can still end it lost and count the miss. A failed loss from a dead letter or
  lost session is likewise excluded, even if an earlier stop note named it. Known loss fences are recovered across
  restarts even when their queue row is missing, from the primary note or the separate loss index. The daemon also
  reads its own separate loss keys for live attempts found in the task log when the index cannot account for them,
  including when it is missing or malformed. The log is scanned once and then followed incrementally while running,
  so a loss published after an empty scan is still found if its index write failed; a present queue row alone does
  not settle a known loss. The daemon never needs to list another ant's attempt keys. If the attempt lookup itself is
  transiently unavailable, the Gone event is retried and its thread is preserved before the lookup so an orderly stop or a
  concurrent takeover cannot claim its attempt.
  The keeper rechecks separate and primary loss and Gone evidence before committing an interruption; a genuine loss recorded
  while it was being published wins and counts once. An unanswered start still leaves a live predecessor's attempt
  alone until takeover confirms it is gone.
  A known takeover whose queue row disappeared keeps the Gone event until the row returns or authoritative history
  confirms absence or a replacement; it never applies to an attempt started at or after the event, and confirmed
  absence clears its evidence.
  A stale queue fence or Ready row is retried, including at takeover; takeover reads the task log for a live
  replacement on the same thread, and cleanup never clears a newer event for that thread: a loss only clears evidence
  when the current task log confirms the handled attempt is still live.
  A replacement found after the takeover window is checked for its own stop and loss evidence before it is ended.
  Primary stop notes are refreshed with bounded reads and their observed fences merged; failed takeover lookups and
  separate fence, loss or Gone reads are retried by the same daemon without holding up other events or retries,
  including when the loss belongs to an unanswered start.
  If the prior note stays unread when the
  stop collects its fences, it is never overwritten,
  even if a retry reads it before publication: the stopping daemon leaves separate evidence for each fence it knows,
  indexed so the next daemon can find it without the due list. A failed takeover lookup keeps that fence and its
  evidence for retry and for the next daemon if needed; a separate-only fence seen in the queue is indexed even when
  the note was left separately, and a restart keeps its takeover pending until the row returns. A retry refreshes an
  absent separate note, which a stopping daemon can publish after the first read. A malformed index can be repaired
  from known evidence; an index write failure does not stop valid evidence from settling. An unanswered dispatcher start is
  named by task and request: if the keeper stores
  it after the stop read the queue, the next daemon finds its fence in the task log and ends it interrupted, not lost. It keeps the note
  until the request is found or expires with no record; a replacement attempt from another request is not held back by
  it. Publishing compares and sets the note revision; a concurrent
  writer's fences and requests are merged and retried rather than overwritten. Transient failures publishing the note
  are retried, and a reload's grace expiry waits for the note even if it was already in flight. The task returns to
  `open` with its assignee kept and is started again on the same thread, as for a lost attempt, but counts no miss.
  With no note, as after a crash or a kill before any stop began, the attempt ends lost.
- **Misses:** attempts ending lost or stalled count, interrupted ones not; the third stalls the task.
- **One thread per assignee:** every attempt, wake and wait of the task for that ant goes to its thread, with its
  session and worktree.
- **Trails:** an attempt at a task of kind `task`, `bug`, `epic` or `review` uses a trail, unless a switch says
  optional: the task's `no_trail` flag, then the [colony's setting](cli.md#colony-settings) (`ants colony set --trails
  optional`, for every ant), then the ant's own `trails = "optional"` ([config.md](config/tasks.md#starting-tasks)); the
  first saying optional is named as the exemption. A decision never does. The rule is set as the attempt starts, the
  daemon reading the colony's setting then, and kept on it, so a switch changed meanwhile applies from the next
  attempt. The daemon checks the live attempt's fence before allowing development. A `run_trail` call from the
  attempt's thread links the started run (saved, inline or for a goal, whatever the run's end) under that fence before
  answering.
  Child runs count through the root; runs from another thread or an expired attempt do not open the gate. A failed
  link leaves the run going unlinked and the answer explains why ([trails.md](trails.md#starting-a-run)).
  An attempt at a task of untrusted origin alone may instead record `task(action: "no_trail", reason: "...")`, a
  1–500 character reason before development, on the live attempt's thread; the tool and the keeper both refuse it
  for any other attempt, naming `find_trails`, `run_trail` with a script and `run_trail(goal: …)`. An attempt that
  recorded a skip under an earlier rule keeps it. A wait, a human's reply and a daemon restart keep the same gate state while the
  attempt stays live. A new attempt starts with no evidence, even on the same thread. If a review was closed asking for
  changes and reopened, its earlier verdict and trail stay in its history, not in the replacement attempt. A turn
  already running under the old attempt cannot join or authorize the replacement; a new trail it starts still runs
  unlinked. When the keeper names a live replacement, `run_trail` gives its fence and tells the old turn to finish;
  start a fresh turn on the task's thread and call `run_trail` there. If an ordinary message arrives while the queue
  still shows the old fence, it is not bound to the replacement; a task wake naming the new fence checks the task log
  directly, and an ordinary message can bind once the queue catches up.
  `task_done` done (either verdict on a review) checks the stored evidence again. `failed`, `task_wait`,
  `task_release` and a human's close do not require a trail. A merge of the task's result closes the task only once
  the attempt has a run or, at an untrusted task, a skip; otherwise the merge wakes the ant to finish the task.
- **Branches:** with worktrees on, before each end the daemon makes and before each declaration, the attempt records
  its branch and whether it holds commits on no ref of the default remote. `ants task show` shows it, `ants board show`
  marks a branch not pushed, and the next attempt's wake names it.

## Waits

The keeper refuses a circular wait and lists the task ids in order, including across boards. The check follows
blockers, children, live task waits, current review rounds and explicit waits on another task's latest unlanded
result pull request. GitHub and Forgejo tabs, queries and fragments refer to the same pull request.
An open review child blocks a released parent from starting again. Before renewing reviews, the keeper checks
the parent and each reopened review against existing waits and blockers. A cycle through a review alone also
stops the request before either history changes. A refusal preserves the previous waits and reviews.
A shared watch on a pull request, a draft label or matching filenames alone establish no cycle.
Leave out the closing dependency or replace the circular wait with a timed wait and ask the lead to order the work.
Keep required reviews in place. On repair after replay, check the first task in the cycle by id for a keeper note with
the chain. The note leaves attempts, waits and verdicts intact.

`task_wait` names a `kind`, what it waits `on` and a `deadline` (a duration from now or an RFC 3339 time, else the
default of the `[waits]` table, [config.md](config/tasks.md#waits)). The ant's daemon watches every wait with its condition
checker, the one sense's reminders use, in one loop per ant with no model. Each wait ends one way:

- `fired`: what it waited on happened.
- `deadline`: its deadline passed first.
- `cannot_fire`: what it names can never happen. This wakes the ant at once.
- `answered`: the person waited on, or the board's owner for them, wrote on the attempt's thread (see
  [what ends a person wait](#what-ends-a-person-wait)). That message is the ant's next prompt, naming its sender, with
  no wake.
- `supplied`: the named person, a board lead, the board's owner or an admin
  ([admin proofs](auth.md#admin-proofs-on-task-waits)) explicitly supplied the missing input. The wake names
  the supplier, and the person supplied for when another, and carries the input as data.

The serving daemon records when a task wake is queued, delivered to its inbox, admitted to a harness slot, and first
produces harness output, makes a tool call or completes successfully. The colony entry carries a bounded snapshot keyed by task,
attempt fence and wake ID. A delivered wake can also report an observed full pool or a slot held by watched background
work until admission. An interrupted publish is eligible for reconciliation once the daemon observes its unsent wake
mark. Recovery checks the stream for the original envelope before retrying an interrupted publish or an overdue wake.
An absent wake can receive one retry with its original envelope ID while the stream can deduplicate it. A wake with
uncertain transport state or one already in the stream keeps its place while waiting for delivery, capacity or startup.
The daemon logs overdue reconciliation and exposes it in the colony snapshot so lead monitoring can route it.

| Kind | `on` | Default deadline | Fires |
|---|---|---|---|
| `task` | a task's id | 3 d | as the task closes, done or failed; `cannot_fire` for a task the log lacks or the waiting task itself |
| `pull_request` | a GitHub (`…/pull/N`), Forgejo (`…/pulls/N`) or the colony forge's (`BASE/ACCOUNT/REPO#N`, `BASE` its base URL, `http://` for a forge served so, [below](#waits-on-the-forges-own-pull-requests-and-runs)) URL; none for the task's own | 3 d | as what blocks it changes, and as it merges or closes; at its first check when the pull request is ready to merge or blocked by something the ant acts on that no wake of the attempt told yet; through the saved trail `pr-blocked` ([ants-pr-watch](../contrib/skills/ants-pr-watch/SKILL.md)) every 5 min (30 min once unchanged ten times) |
| `ci_run` | a CI run's URL: GitHub Actions (`https://github.com/OWNER/REPO/actions/runs/ID`) or Forgejo Actions (`https://HOST/OWNER/REPO/actions/runs/N`) with the shipped trail; the colony forge's (`BASE/ACCOUNT/REPO/runs/ID`, `BASE` its base URL, [below](#waits-on-the-forges-own-pull-requests-and-runs)) | 2 h | as the run ends, with its conclusion, through the saved trail `ci-run` ([below](#ci-runs-through-the-trail-ci-run)) every 5 min (30 min once found running ten times); `cannot_fire` for a reference the trail cannot read, or with no `ci-run` saved |
| `command` | a command's name, part of its command line, to wait on those of the turn's background commands it names (all with no `on`, and on Windows, which tells no command lines, when none matches); set by the daemon at a turn's end, each command with its pid | `prompt_timeout`, else 24 h, at most a day | as the watched processes exit. Harness notices, including exit status where available, arrive separately. `cannot_fire` when none of the named commands is seen at the end of the turn or when the harness stops first |
| `person` | an ant's or human's name | 1 d | `answered` only as that person replies by one of [its keys](#what-ends-a-person-wait); to wait for a child to close, use `task` instead; to wait for an approval of an anthub pull request, wait on its `review`, never on a person |
| `input` | the person expected to provide a file path or other missing input | 1 d (`person`'s) | `supplied` by the named person or a lead of the board, through the keeper; ordinary messages and notes do not satisfy it |
| `time` | none | needs one | at its deadline |
| `review` | the head commit under review, optional; `pull_request` names the pull request under review, linked as the task's result | 3 d (`task`'s) | once every review of the round is closed, or one asks for changes or is closed failed ([Reviews](#reviews-and-rulings)) |

An armed `pull_request` wait on blockers the ant was told to clear is marked in `ants board show` and `ants task show`:
`told blocker: only the ant clears`. The mark is kept on a replacement wait for the same pull request and attempt;
a new check that clears the blockers removes it. The board's lead's digest flags it after ten minutes parked, with the
task, pull request and blockers. GitHub and Forgejo waits may be marked this way; on the colony's forge, setting a wait
again on blockers already told is refused, as [below](#waits-on-the-forges-own-pull-requests-and-runs). A wait on the
colony's forge is marked too when it was set while the forge was still checking the pull request.

Each firing wakes the ant on the attempt's thread with how the wait ended and, for a pull request, a CI run or
reviews, what the check saw, as data, not instructions. A wait's wake replaces the wake of the attempt's previous wait while that one
still waits in the ant's queue.

An ant woken on a parked task by something else (a message, a reminder) may call `task_wait` again: the new wait
replaces the armed one, which fires no more. A refused `task_wait` leaves the armed one in place.

Set a `command` wait on the task's attempt thread, where the daemon can watch that session's background commands.
When `on` names a command, the call refuses it if the daemon does not track it there; it leaves the previous wait
unchanged and suggests a `time` wait instead. The deadline still wakes the attempt if no command end was reported.
If a prompt limit or cap cancels the turn after that call saw the command running and the command is no longer seen at
the turn's end, the wait fails (`cannot_fire`), saying that the prompt was cancelled and no exit status was observed;
it does not report the command as unseen. If it still runs at the turn's end, the wait watches it as usual.
Use a `time` wait to check work running on another thread or outside the session, such as a detached check whose
output or exit file the ant polls.

**A pull request as the task's result.** With `result: true` (or no `on`, waiting on the task's latest linked pull
request), the pull request is linked to the task as its result; once merged, the daemon closes the task `done` with
the merge commit, with no turn, unless the acceptance asks for work after the merge (it says `after the merge`,
`after merging`, `after merge` or `post-merge`). With `publish = "draft-pr"`, the draft pull request the daemon opens at
a turn's end is linked so, and a `pull_request` wait with no `on` waits on it.

A task whose result is a pull request is not closed as done before its commits land. The result is the latest pull
request linked, as a wait with no `on` takes it, and it landed when its link records a merge (`merged`: the keeper's
forge state, or the check of a GitHub or Forgejo pull request, records the commits as it lands, and a merge that told
no commit fires the wait rather than close the task). A pull request that carried the commits of an earlier one lands
the task once it is linked after it (a pull request may be the result of several tasks, and its landing closes each).

The keeper holds to it for every close as done of such a task, after the trail rule and the checks of the reason: an
ant that manages no board is refused (`task N is not done: its result, pull request URL, has not landed`), and a lead
of the board or a human may override with its reason recorded as `override: result pull request URL not
landed; REASON`, only after recording a handoff to a live task with a named ant or human and the same latest unlanded
result, or explicitly abandoning the result. The original stays live when neither is recorded. A successor cannot close
early without an onward handoff or recorded abandonment, even if it closes as failed or links a newer landed result.
Each inherited open result remains an obligation independently. Abandonment is not landing. A handoff can repair an
older override without reopening it. `ants task handoff TASK TARGET [--pr URL]` (MCP `task` action `handoff`, `on: TARGET`)
records it; `ants task abandon TASK --reason TEXT [--pr URL]` (MCP `abandon`, `reason`) records explicit abandonment.
`ants task hold TASK --reason TEXT --until WHEN [--pr URL]` (MCP `hold`, `reason`, `deadline`) records a deliberate
hold with its owner and future resumption condition; `ants task resume TASK [--pr URL]` (MCP `resume`) clears it.
An onward handoff carries a hold to the live owner; when handoffs converge, the earliest applicable hold across
closed predecessor paths is reported unless explicitly resumed by the successor. An expired hold
is reported, never automatically merged or used to bypass review or checks.
`task_done` done turns the ordinary ant's refusal into a `task_wait` on that pull request with `result` and says so,
keeping the reason given as a note on the task; the task closes `done` as the pull request lands. A pull request
closed unlanded wakes the ant, which links a new one (`task_wait` on it with `result`) or closes the task as `failed`
with the reason. A task with no pull request linked, a review, a decision and an ordinary close as failed remain
unaffected. Missing or stale forge evidence does not report an owner gap; an open pull request must be known before
that finding is reported.

A daemon that runs no trails, or a colony with no trail `pr-blocked` saved, fails every GitHub or Forgejo `pull_request` wait at once
(`cannot_fire`, saying why). A failed check with a missing command (shell exit 127) also ends the wait immediately.
For a `/pulls/N` link to a host outside the colony forge, a check failing before one has
succeeded asks the host's `/api/v1/version` with `curl`, and a definite answer of no Forgejo (a 4xx but 401, 403, 408
and 429, or a 2xx without a version) ends the wait. A check failing otherwise (`gh` signed out, the forge out of
reach, a sign-in refused, a rate limit, a server error) is logged as a warning and tried again later, until the
deadline. At the third failed check of a `pull_request` wait in a row the daemon wakes the ant once on the task's
thread with the last error (redacted, as data), the wait staying armed so a later success fires it as usual, and a
check that does not fail starts the count again: the ant can choose another wait instead of learning nothing until
the deadline. A wake that fails is sent again at the next failed check.

### Resume execution status

A fired wait returns the live attempt to `active`. The attempt keeps its owner and thread while its wake waits to
be taken up. `ants task show`, `ants task list`, `ants board show`, the board in `ants chat`, and MCP task views
show the resume separately from task state:

- **Queued** means the daemon observed the wake enter the queue. The age starts at the observed queue time. It is
  recorded only once the stream accepted the wake; a daemon stopping in between leaves it to delivery or to wake
  recovery, which take the time the stream stored the wake.
- **Delivered** means the daemon observed delivery of the matching wake. The age starts at delivery.
- **Admitted** means the wake reached an available harness slot. The age starts at admission.
- **Started** means the daemon observed turn activity or successful completion for the matching wake. The time is
  an observation of that turn and carries no claim about whether the turn is still running. A steering message that
  cuts the wake before it produces output can take that turn over: its progress starts the same resume. A takeover
  that has not started does not mark the wake started, and its own end still follows the turn-end rule.
- **Unknown** means the worker's current snapshot has no usable evidence for this wait. This includes older
  daemons, expired or omitted observations, and person replies with no matching synthetic wake.

Task details show time since queueing for a delivered or admitted wake and delays between milestones with
timestamps at both ends. A confirmed capacity hold on the matching wake is shown before admission, including when
a slot remains reserved for watched background work. The wait outcome explains why the wait fired. Elapsed times
alone establish no cause for a delay.

For the current fired wait, the optional `resume` object in task and board JSON carries `state`, the
`attempt_fence`, `fired_at`, the wait `kind`, `outcome`, and `on` when set. It includes `wake_id` for a matching
record and `queued_at`, `delivered_at`, `admitted_at`, and `turn_started_at` only when observed.
`capacity_hold` is present while the matching wake has a reported hold and neither admission nor start has been
observed. Its values are `pool_at_capacity`, `watched_background` and `spend_cap`. A task wake held for the ant's
own or shared daily spend cap stays queued without a new turn, and is retried after 00:00 UTC or a cap change;
no new attempt starts while that cap holds, even with a fallback. A wake already waiting for a harness also checks the
cap when a slot frees: if reached, it gives the slot back without prompting or stalling the task. The colony entry and
the digest's held item name the cap and its reset for the ant and its wakes. If an older daemon already consumed the
wake, or the attempt is still idle after reset, send one nudge or re-wake, never both.
A replacement
wait or the attempt ending removes the previous resume from the view. The `active` state and `--state active`
filter still describe ownership.

### Waits on the forge's own pull requests and runs

A pull request of the colony's own forge (`BASE/ACCOUNT/REPO#N`) and its check runs (`BASE/ACCOUNT/REPO/runs/ID`), `BASE` the forge's
base URL as its announcement gives it (scheme, host and port: `http://127.0.0.1:14840` for a forge served so), need no
trail and no polling: the forge puts what it holds into the bucket `ants_forge_state`, and the keeper (`ants keeper`)
judges every armed `pull_request` and `ci_run` wait on them from the latest value of its key, in a pass at each change, at
each append to the task log, at its start and every minute. The ant's own daemon does not check such a wait.

- **Pull request:** the wait fires as the blockers change (once per content: a state read again, or put again with the
  same blockers, wakes nothing), at its first look when the pull request is ready to merge or blocked by something the ant
  acts on that no wake of the attempt told yet, and as the pull request lands (`landed as commit SHA`) or closes. A
  pull request linked as the task's result that lands closes the task `done` with the merge commit, with no turn, under
  the rules of [a pull request as the task's result](#waits). Two changes of the pull request's standing wake the wait
  once as each begins, the wake naming it before what blocks the pull request:
  - **Approvals fell short:** the forge blocks on a review (a `review` blocker), an approval it holds is of an earlier
    commit than the head (a push cleared it), and no review task of the head is open. The wake says to ask for a
    re-review (wait on `review` for the new head); with one asked, nothing is told, since the reviewers are known.
  - **It conflicts with its base:** the forge has a `conflict` blocker. The base moving on while it conflicts, or other
    files coming to conflict, wake nothing: only whether it conflicts is a change.

  Reordering blockers, moving in the merge queue and changes in the number of commits behind the base leave the
  wait parked. A pull request becoming ready to merge still wakes the wait.

  A `pull_request` wait set while every blocker of the pull request that the ant acts on (a failed, cancelled or
  stopped required check, a conflict, a review asking for changes, a draft) is one the attempt's last wake on it told is refused:
  it would wake for none of that again and park until its deadline. The refusal names those blockers and the check
  runs still running on the head; fix them first (push, rebase, answer the review), or wait with `ci_run` on such a
  run (or the run of a rerun), or with `time`. Blockers that clear by themselves (approvals pending, checks queued or
  running) leave the wait to park, and a new blocker the ant acts on beside them wakes it at once. A push the forge has
  not checked yet leaves the blockers standing, and the wait is refused until it has.

  A required check stopped after runner retries were exhausted wakes the parked author once, naming the check and the
  available runner-failure reason, and saying to manually rerun it. It is actionable even when already stopped at the
  wait's first look. The forge carries the reason in the blocker itself when available; a detail added or changed
  later does not wake again. Anthub currently leaves `act: false` for a stopped check. Queued/running checks and
  transient retries stay quiet; repeating the same facts does not wake again. The merge gate remains in place: ants
  does not rerun or merge automatically.

  While the forge works out whether the pull request merges, it shows the blocker `checking mergeability`: a state it
  passes through, so the wait is not judged while it shows (nothing wakes as it comes, and the pull request is judged
  once it goes, against the last judgment: the same blockers wake nothing, a changed state does). A pull request that
  keeps showing it wakes nothing but its deadline.

  Waiting again on a pull request in a standing the last wake of the attempt told stays parked, unless that standing
  is blockers the ant acts on, which refuses the wait (above).
- **Check run:** the wait fires as the run ends, the wake carrying its conclusion, and for a failure its summary and log
  tail as quoted data from outside trust.
- **Reviews:** a review task of a pull request whose reviewer the forge records as having reviewed its head commit closes by
  the keeper as `done` with that verdict (`approve` or `changes`), so the author's wait on review fires with no one
  posting on the board. The keeper selects the target when several pull requests are linked and records it on the
  wait as it arms it. A review child of the wait's round and head overrides that target, including when it names no
  pull request; without a current child the author's daemon uses the recorded target, then the latest link. It
  observes their verdicts in the task log and needs no forge credentials.
- **A key that is missing** means the item is gone (`cannot_fire`) only when the forge's `meta.<source>` says it covers
  the time the wait was set and was put less than 5 minutes ago, both by the clock of the NATS server; until then the wait
  pends, so a forge not yet synced, down or restored from a backup moves no wait. For a URL of another account than the
  `account` the announcement names, the announcement's `boards_covered` must also be later than the time the wait was set
  (an announcement that tells none counts as covering). A value put by a source other than the newest announced counts
  as missing.
- **Notices:** the forge's events on a task's thread ([auth.md](auth.md#issuing-and-revoking-credentials)) deliver no second
  wake for what such a wait delivers: while a `pull_request` wait on the pull request is armed only `commented` notices
  reach the thread, a failing `checks` event of a run an armed `ci_run` wait names and a `reviewed` event of a reviewer under
  an armed `review` wait are left out, and a closed task is told nothing. Acks of events follow what they store.
  Only a member of the announcement's `account` is one of the colony's own: another account's member of the same name
  is not the wait's ant, nor a review task's reviewer. A forge announces its `account` before its events are read: an
  event of a source with none (missing, expired, or of the form before accounts) is retried for 2 minutes from when it
  was stored, then read as an event of a forge none of whose members is the colony's own, so it links no task and
  silences no notice.
- **Colonies with no such forge** run none of it: without the bucket the keeper retries quietly every minute.

- **One form.** A task stores a pull request of the forge as `https://HOST/ACCOUNT/REPO#N` only. A `pull_request` wait
  or a pull request link naming one on the forge's origin (the `base_url` its announcement gives) in the form of a page
  (`https://HOST/ACCOUNT/REPO/pulls/N`, `/pull/N`, a path after the number, a query or a fragment ignored) is stored in that form
  (the wait's `on` and the link's `url` and `number`), and `task_wait` with `result: true` or on `review` takes the two
  forms for one pull request. A URL of that origin naming no pull request the forge can hold (no account, as
  `https://HOST/REPO#N`; `ACCOUNT` or `REPO` not of lowercase letters, digits, `-` and `_`; a number of 0; another kind
  of page) is refused with the form to name. Only the syntax is checked: the forge is not asked at arming, so a
  repository the forge lacks is stored as named and its wait ends as `cannot_fire` once the forge's announcement covers
  the wait. A `pull_request` wait naming a pull request in the form `https://HOST/ACCOUNT/REPO#N`, or a `ci_run` wait
  naming a run as `https://HOST/ACCOUNT/REPO/runs/ID`, on another origin than the forge's (another host, port or
  scheme) is refused with the forge's form, as it could never fire; one armed before the announcement ends as
  `cannot_fire` once, and arming it again is refused. Until the keeper has read an announcement, and on a colony with
  no forge, every URL stays as named, a `/pulls/N` one a Forgejo page. After the announcement, the keeper stores every
  earlier page link of the forge's pull requests, closed tasks' too, in the forge's form where it stands
  (`link_replaced`, which only the keeper makes), the merge of a landed one recorded on it; a pull request linked in
  both forms keeps its last link, so the last pull request linked stays the result. A task then proves a landed pull
  request of the forge from its links alone, as the worktree sweeper does. Linking a non-GitHub `/pull/N` page as a result or for review requires an
  announcement naming that origin. URLs of another host, and GitHub's, are never rewritten.

The design, with the bucket's keys and its guarantees, is [design/forge-waits.md](design/forge-waits.md).

### What ends a person wait

A `person` wait ends only on a message carrying an exact key to it, never by reading what a message says. The message is
the ant's next prompt. The keys:

- **Any message by the person on the attempt's thread**, a channel post or a direct message, however addressed: the
  thread names the attempt, which has one wait at most. A channel post of the person on that thread prompts the ant
  even when it mentions nobody or another member, as long as the ant is a member of the channel. A human acting through an assistant counts as the human while
  the human's grant names the assistant: a message the assistant sends with `on_behalf_of` the human is the human's.
- **An answer to a question** the ant asked on the attempt's thread (`ask_human`), by the person waited on: the
  question names its thread. A question the assistant passes on to the human is answered by the human's own answer.
- **`ants reply TASK TEXT`**, by which the waited human replies on the thread of the task's live attempt to its ant;
  it fails, sending nothing, when the task has no live attempt waiting on that human ([cli.md](cli.md)).

The board's owner answers a `person` wait on anyone of the board by the first and third keys, as if the person waited
on had sent them: a message on the attempt's thread, or `ants reply TASK TEXT`. The firing names who answered, and
`ants task history` and MCP `task show` mark the event `(answered for ganondorf by quang)`. The person named still
answers their own wait, a lead its own included. Another human's message ends nothing.

A message with none of these keys, on a new thread, another thread, or a direct message naming no task, ends no wait:
the ant gets it as any other message and may end its own wait. A message sent before the wait was set ends nothing.
Task notes provide context for the ant's decision and leave the wait state alone. A prompt on the attempt's thread
after a wait has been set includes up to three recent task notes, even when the session is already open. Check the
notes and `task show` before waiting for a person. Reuse a recorded decision that answers the question and ask any
still-open question on the attempt's thread.
An approval of an anthub pull request is not a person's answer: an ant waiting on one waits on the review.

### Supplying missing input

Use `task_wait` with `{"kind": "input", "on": "alice"}` for a path or other text that a lead may relay. Use `person`
for a personal answer or decision instead (an approval of an anthub pull request is a `review` wait). When a wait names a human, the daemon posts a **Reply on task**
notice on the attempt's thread. Open it for context or, for a `person` wait, reply there as the named person.

- **Named human:** `ants task supply-input sq-1rm 'assets/menu icon.svg'` or `/task supply-input` in chat. Under Work,
  select the task on its board: `r` opens its thread, and `i` prepares **Supply input** with the displayed revision.
- **The board's owner:** `ants task supply-input` as the named human does, whoever the wait names.
- **An admin:** `ants task supply-input` from a device carrying the admin role ([auth.md](auth.md#admins)), whoever
  the wait names. For a wait naming another, the CLI signs the request with the device's credentials; the keeper
  checks that proof ([auth.md](auth.md#admin-proofs-on-task-waits)) and refuses, naming why, one from a revoked, web or
  other device without the role.
- **Board lead or named ant:** call MCP `task` with `{"action": "supply_input", "task": "sq-1rm", "input":
  "assets/menu icon.svg"}` from a trusted thread. No reply from the named person is needed when a lead supplies it.

The keeper applies the action only to the same live attempt and still-armed wait. To act on a particular notice
instead of the current wait, include its `--wait-revision` (MCP `wait_revision`), also shown by `task show`.
`ants task history` records the supplier and the input, with `(answered for ALICE by SUPPLIER)` when another
supplied it, and the same attempt resumes once with that data on its
original thread. Input is text of up to 2000 characters and stays in the task log; do not include secrets.

### CI runs through the trail ci-run

The daemon knows no CI host. A `ci_run` wait hands its `on`, as written, to the colony's saved trail `ci-run`, which
the daemon runs as a [watcher](sense.md#watchers) runs a trail: its reads in the ant's workdir and environment under
the ant's allow rules, with `{"run": on}`, plus `"token_env": "FORGEJO_TOKEN"` when that variable is set. The trail
answers whether the run is done and its conclusion:

| The trail returns | The wait |
|---|---|
| `{"done": false, "output": …}` | waits; the next check comes as the interval says |
| `{"done": true, "conclusion": "failure", "output": …}` | fires; the wake carries `conclusion: failure` and the output |
| `{"unknown": true, "output": why}` | `cannot_fire` at once, the wake carrying why |
| an error, or another shape | nothing; checked again later, until the deadline |

A daemon that runs no trails, or a colony with no trail `ci-run` saved, fails every `ci_run` wait on a GitHub or Forgejo run at once
(`cannot_fire`, saying why). The skill [ants-pr-watch](../contrib/skills/ants-pr-watch/SKILL.md#a-ci-run-the-trail-ci-run)
ships one reading GitHub Actions through `gh` and Forgejo Actions through the Forgejo API; a human saves it once for
the colony with `ants trail save ci-run.py` and adds the allow rules for its reads (`gh run view *`, `curl` on the
Forgejo API) to each ant's `allow`. Another host (GitLab, Buildkite) is a function added to that trail, the rules for
its reads, and a new save under the same name; the daemon needs no change.

## Reviews and rulings

**Reviews.** A board's review policy (`ants board create|set --review ASPECT=WHO`, up to 8 rules) names who reviews
each aspect. Use `ant:NAME`, `human:NAME`, or `team:NAME`. A named rule may specify an alternate, for example
`--review architecture=ant:impa,ant:zelda`. On the colony forge, the alternate applies only when the primary authored
the pull request. For work outside the colony forge, the alternate applies when the primary is the task worker.
Team rules choose from eligible team members with the fewest open reviews, ties by name. Each aspect needs
a distinct reviewer. The task's worker and, on the colony forge, the pull request author and last pusher are
ineligible, including after an account rename. An ant whose colony entry says `dispatch = false` is skipped for
team and named reviews nobody has started. When no free eligible team member remains, including after reservations
for other aspects, and a member has dispatch off, the review is left unassigned in the board's pool; a named ant
with dispatch off also leaves its review unassigned unless a named alternate applies for an author conflict. An ant
without a colony entry keeps the default, dispatch on. The pool review has no area, so it is not pulled
automatically; the lead's digest names it for assignment. An open pooled review keeps an eligible assignee assigned
by the lead when the policy still goes to the pool.

A `task_wait` of kind `review` creates one child per rule at the parent task's priority. A new review wait checks
the current head and selects a replacement for any reviewer who became ineligible through independence. A live
attempt, or a verdict on the same head, keeps its reviewer when dispatch changes or a named reviewer's colony entry
expires; an idle assignment to a disabled reviewer is otherwise cleared. The task worker and, on the colony forge,
the pull author and last pusher remain ineligible. If no peer is free and the policy sends the review to the pool,
the keeper releases a live reviewer who became ineligible and leaves the review unassigned. A review wait with no
eligible assignment is refused before parking when the policy cannot send it to the pool. Ask the board lead to
correct the review policy, then request review again. A named alternate can resolve an author conflict. A last-pusher
conflict alone requires an eligible primary.
At a new head, the colony forge also asks each reviewer whose earlier change request still blocks the merge, beside
the policy's reviews; a reviewer the policy already picks gets one review. The author's wait counts these re-reviews
and names any reviewer who cannot be asked, such as a retired or disabled reviewer or the head's last pusher. The
other reviews go ahead. A policy aspect with no eligible reviewer is also reported to the author and lead; it stays
reported across forge passes and keeper restarts while the evidence is missing or stale, and clears when an eligible
reviewer appears. A request made at the current head is the author's to answer: push a new head, then wait on
review at that new head. A push alone asks nobody; never create the re-review task by hand. The current-head request
gets no re-review and is still named in the wait's wake. If a reviewer already reported as unaskable asks for changes
at the current head during the wait, the wake asks the author to answer those changes instead of repeating the old
gap; a request still at an older head keeps the gap and its remedy. A fresh forge record at the wait's head with no
`changes` entry for an unaskable reviewer removes the old gap, whether the request was dismissed or superseded by an
approval. The record must belong to the active forge's origin (case-insensitive); missing, stale, other-origin or
other-head evidence keeps the gap and reports unknown provenance.
When the colony forge's announcement is missing or stale, a wake still reports unknown for its own pull requests;
GitHub and Forgejo pull requests get the policy's reviews alone, with no forge notice in any of those cases.
An open re-review closes as no longer needed when its pull request is closed or landed, or its request is dismissed
or answered at that head.
On the colony forge, a verified missing first approval also requests missing aspects automatically, even while CI
runs and without an author wait. An explicit review wait shares those children; it does not duplicate them. A failed
review is not retried by a new wait or a keeper restart: its reviewer or a lead must reopen that review task.
Automatic dispatch leaves unrelated author waits alone and does not approve, arm or merge anything.
On the colony forge, link the PR once its state includes both the author and last pusher. The forge publishes a
last pusher only from a verified push of the current head: when the state has none, the wait is refused, and a new
push of the head by a member (an empty commit will do) lets review be requested again on the new head. Use the
current head for `on`, or omit `on` to review the published head. An armed wait on a superseded head wakes with a request to review again.
Each review names the head and the pull request under
review, the task's latest linked as its result that the colony's forge does not hold closed without landing (a probe
or duplicate opened later and closed leaves the review on the open one, and one the forge does not know is passed
over), else its latest linked. A pull request the forge's state lacks is one it has yet to publish, and a wait on
review naming it is refused until it does, unless the forge's announcement, however old, covers every change made
before the task linked it: then the forge does not know it (a URL of a wrong account, repository or
number), and the wait is refused naming the URL: link the pull request as the forge names it and remove the wrong
link with `remove_reference` ([References](#references)). Give the pull request under review to the wait
as `pull_request` (`{"kind": "review", "on": HEAD, "pull_request": URL}`), or link it with a `pull_request` wait's
`result`. A pull request linked while a review is
open reaches it, whatever the task waits on then; the reply to a wait on review says when the task links none. The
keeper records the selected pull request on the wait it arms, so the author's daemon can judge its verdicts from the
task log without forge-state access, including when several pull requests are linked. A review child in the wait's
round and at its head supplies the target, including none when a link is removed; otherwise the recorded target, then
the latest link, is used. The keeper can select an older pull request when a newer probe closes unlanded. The
reviewer's daemon starts it beside the task it builds; the reviewer posts the verdict on the pull request the review
names (on the change's own, where it names none), then closes it with `task_done` `done` and its verdict, `approve`
or `changes`, the reason saying what to change for `changes`; `failed` says the review could not be made, not that
changes are needed. `done` without a verdict is refused on a review, and a verdict on any other kind. A review closed
on the board alone leaves the forge's own approval rules waiting. The author's wait fires once every review of the
round is closed, or at the first one asking for changes or failed, its output one line per review naming its verdict,
or that it was not made, with the reason. The author's daemon needs no forge credentials to observe those verdicts,
even when the task links several pull requests. A task closed closes its open reviews `failed`, not made. A review is the reviewer's task like any other: the turn-end rule holds, and `task_release` sends it to the
author's lead. A wait on review is refused on a board without a policy. No requester creates a review task; only the
keeper does.

**Rulings.** A task of kind `decision` asks for a ruling only its assignee or a human makes, closing it with
`task_done`, the ruling as the reason. An ant creates one assigned to its lead (or unassigned, for the lead to route)
and waits on it with kind `task`; the lead may assign it to a human. A question needing no record is a message, with a
`person` wait on whom it asked.

## Clocks, stalls and the lead's digest

The daemon of each ant that leads a board's team, or a team above it, refreshes the board and queue after changes to
the task log or queue and at least once a minute. Colony updates reuse that task and queue snapshot while refreshing
worker health. It uses the NATS server clock to measure time from when the task came under its queue entry
([config.md](config/tasks.md#clocks)):

| Entry | Clock (default) |
|---|---|
| `ready`, assigned to an ant, no attempt started | `assigned` 2 h; `urgent` 30 min at priority 0 or 1 |
| `pool`, unassigned or assigned to a team | `unassigned` 1 h |
| `parked` on a wait | the wait's deadline plus 10 min, for the ant's daemon to fire it |

A `running` attempt or a fired wait has no clock (the turn-end rule keeps them), nor has a task assigned to a human. A
task past its clock is stalled, asked of the keeper as the lead: of several leads' daemons the first stalls it. A
stalled task reaches the board's lead at once, the next lead up the team forest each `escalate_after` of the lead's ant
later, and past the top lead the board's owner as a notice; a note, an assignment or a reopening starts its climb
again. A ready task assigned to an ant that is held, but does not go back to the pool, stalls with the hold in its
stored reason, such as a daily spend cap (until 00:00 UTC), a pause or a provider rate limit, and for how long when
known. The board's lead and the leads above see that reason in the stalled line, even after the separate held-assignee
line is gone; a missing colony or assignee queue read, or an ant held by nothing, leaves the clock's reason alone.

The lead's notice is one digest, an own wake from `ants` on thread `digest-<lead>`, replacing the last one while it
still waits in the lead's queue, sent only when it holds something new: the stalled tasks that reached the lead, the
tasks whose assignee is held (served by no daemon, its daemon unable to read its inbox, paused, signed out, held by a
provider limit or failing to start its harness, with no fallback answering) or reports health but takes no work
(draining for a reload past its replacement deadline or for its removal, a prompt silent past its report limit, or
not accepting work with no hold named past a 10 min grace), each line naming the cause and for how long; a drain within its deadline ends
on its own and is not named, nor counts its ant idle; so does a daemon stopping while its last prompts finish, and
one starting before its inbox reports. An ant moving from one of these causes to another keeps its one
line, told once, until it serves again. The digest also names the pool tasks no member pulled within 5 min while ants
under the pool's team are idle. To the board's lead it also names each wake of a live attempt that never started its
turn: the start, fired wait, supplied input, failing checks or reminder wake that the ant's daemon records on its
colony entry as queued, delivered or admitted but not started, after one try of that daemon to recover it, past 5 min
(15 min delivered to an ant busy with other work). A wake still queued or delivered but not admitted behind a turn
progressing on its own thread, or behind progressing work at the ant's harness cap, is not named as undelivered.
The worker reports admitted handlers and their latest progress (or admission); a handler waiting for a slot, or the
wake's own handler, does not excuse it. The worker's prompt silence limit applies (10 min by default, at least 5 min),
and a daemon-held prompt does not count as silent. Temporary progress does not withdraw a digest naming the wake. If
other new work replaces an unread digest that named it, it can be told again when silence returns; a digest already
taken up counts as told once.
Each line names the attempt, the stage it stopped at
(`wake_not_queued`, `wake_queued_undelivered`, `wake_waiting_capacity`, `wake_delivered_not_admitted`,
`wake_admitted_not_started`), how long and `ants queue <ant>` to look closer. A wake is told once, whatever stage it
moves to, and a new wake of the task once more; a started turn, however long, an armed wait and a wake whose turn
passed are never named, nor is a wake of an ant held as above, whose held line comes first. Even when the list is cut,
the digest checks each wake on the list. A missing record or a record with no recovery attempt supplies no evidence
either way. A failed colony read supplies no evidence of an offline or idle ant. A failed queue read supplies no evidence
that the holder has spare capacity. A contradictory queue entry pauses queue-based judgments for that task. An
incomplete task snapshot pauses judgments for that board, and an unavailable server clock pauses timed judgments.
An unread digest stays queued if an incomplete read prevents a safe replacement. A board whose team has no lead, its
own or above, gets no clocks, stalls, digest or notices. `ants doctor` warns of it.

The digest also names a focus hold that would otherwise hide work: an open task in the board's focused milestone is
blocked by, waits on, or was the `discovered_from` source of an open task the focus holds. It names both tasks, each
relationship and the policy's actual reason, and gives the scope-add command when it can clear the hold. A manual review
created as a task can be scoped; a review of kind `review` follows its parent and cannot be scoped separately. A task
already in another milestone must be carried over first; a freeze can require an exception as well. Eligible
prerequisites, bugs and unrelated backlog are not alerts. Clearing the hold clears the digest item, without changing
scope or dispatch; an unread digest containing only that item is withdrawn without a fresh wake. The primary board's
lead is told; a held task on another board is also shown to that board's lead. An incomplete policy or global task
read preserves every previously reported focus pair, including remote held tasks. Adding or firing a live task wait
changes the digest identity for an existing discovery or dependency, so the unread digest shows the new relationship.
A changed hold, milestone or next action also replaces the unread digest; an unchanged observation sends nothing.

### Recoverable assignments

An assignment to an ant is pinned: past its clock the task stalls and waits for the lead. One marked recoverable
(`ants task create --assign ANT --recoverable`, `ants task assign ID ANT --recoverable`, or `recoverable` of the
`task` tool's `create` and `assign`) may go back to the pool instead. Whoever may assign the task marks it, with the
assignment or later by assigning it again; an assignment without the flag clears the mark. `show` names the mark
beside the assignee, and `history` each assignment's mark and any move.

A recoverable task `ready` for its ant past the `assigned` (or `urgent`) clock, while that ant is held (served by no
daemon, paused, signed out, held by a provider limit or failing to start its harness, with no fallback answering, or
held by its own or shared daily spend cap whatever its fallbacks) or at its `max_held` cap, goes back to its board's
pool once: the leads' daemon asks the keeper for a `recovered` change
naming the task's last record, its reason saying why, and the mark is cleared. If the ant starts the task first, the
record has moved and the request is answered `changed`: the task stays. Any member of the board's team whose
capabilities name the task's area then pulls it as any pool task, under the same trail and capacity rules, and the
`unassigned` clock starts with the move: the move is no stall, only a stall of the pool task reaches the lead.

Never moved: a task with a live attempt, an assignment not marked recoverable, a task assigned to a human or a team, a
review or a decision (the keeper refuses the mark on either), and a task on a paused board, which has no clock. A ready
task whose ant is idle and served stalls past its clock as a pinned one does, as does one whose ant's colony entry or
queue could not be read. A known hold is recorded in a pinned task's stall reason; a recoverable task with no area
goes back to the pool and, pulled by no one, stalls on its pool clock.

### Blocked work

`ants board blockers [PREFIX]`, the end of `ants board show` and `ants task show`/`why` name the blocked work of the
boards, derived on demand from the tasks, boards, teams, colony entries and queue the CLI reads, the same for every
client (`ants_client::blockers`). A board whose team has no lead shows its blockers too.

| Kind | What it is | `cause_code` |
|---|---|---|
| `wait_cycle` | Tasks waiting on each other in a circle, across boards: dependencies, open children, review waits, task waits and waits on another task's unlanded pull request, as the keeper's cycle check reads them. One blocker per cycle, its task the first by id. | `circular_wait`, `circular_wait_leadless` (a board in it has no lead), `circular_wait_unattributed` (a task's history could not be replayed: no episode or elapsed time) |
| `unserved_worker` | An ant holding or due tasks of a board that it cannot take up: one blocker per board and ant, its task the highest priority. A fallback answering for the harness, a reload drain within its deadline, a daemon stopping, a healthy turn and a task assigned to a human are not blocked. | `served_by_no_daemon`, `not_served`, `reload_overdue`, `removal_draining`, `paused`, `signed_out`, `provider_limit`, `harness_failing`, `prompt_silent` (a prompt past its report limit with no progress), `not_accepting` (live, taking no work, no hold named), `at_cap` (ready tasks only) |
| `result_stack` | An unmerged required result with no tracked live owner, an expired deliberate hold, or a conflict at the root of a stack. The stack follows required parents and names affected tasks, including older overrides. The lead's digest names it; missing or stale forge evidence is unknown, never clean. | `result_owner_missing`, `result_hold_expired`, `result_root_conflict` |
| `focus_hold` | A focus holds an open task that an open task in a focused milestone is `blocked_by`, waits on (`task wait`), or names as `discovered_from` (including a manual review created as a task). The primary task is the focused one; the held task is related. One blocker per pair, naming all recorded relationships. | `focus_backlog_off`, `focus_spillover_off`, `focus_frozen` |
| `missing_review` | The first approval remains missing for strictly more than ten minutes of verified coverage, including unresolved dispatch failures. The board and lead digest name the task, owner, pull request, exact head, elapsed time, cause and safe action. Stale evidence is unknown and explicit holds are held, outside the blocker count. An approval-blocked pull is never also eligible and idle. | `no_policy`, `missing_aspects`, `failed_review`, and the keeper's evidence or hold reason |

Each blocker carries an `incident_id` that stays the same across reads (`wait_cycle:A->B->A`,
`unserved_worker:BOARD:ANT`, `focus_hold:FOCUSED:HELD`, `missing_review:TASK`), an `episode_id` for an attributed wait cycle or a missing review, its `task` and up to 10 `related_tasks`
(each with its board and state, and its title unless of untrusted origin or, in `ants board show`, of another board),
its `owner` (`board`, `team`, `board_owner`, `assignee`, `lead`), a `cause` of at most 240 characters naming tasks by id
alone, `since` and `elapsed_secs` by the server's clock, and a `next_safe_action` of at most 200 characters: the
dependency to remove or the wait to replace with a timed one (never a required review), or the daemon to start, the
pause to resume, the harness to sign in, and the task to assign elsewhere. A read that fails (a board's tasks, the
colony, an ant's queue entries, the forge's state) lists the detector under `unknown_detectors` and makes no blocker.
A team directory that cannot be read lists the wait-cycle and unserved-worker detectors there too: their blockers still
show, naming no lead and no board as leadless.
Missing-review blockers also carry `pull_request` and `head` as structured fields; their cause and safe action
reflect the current dispatch obstacle, and the same episode stays in place when that obstacle changes. The lead
digest alerts once per episode and lead across restarts; a changed cause replaces an unread entry without another
alert, and resolved or held episodes are not active blockers. A restarted lead withdraws or replaces a previous
unread entry even when no gap remains; uncertain evidence leaves it in place. The board lead is eligible immediately after
qualification; leads above it follow their configured escalation interval in verified time beyond the threshold.
On a colony with a forge, idle eligible pull requests and recurring CI failures are listed there as not judged; with no
forge they are left out. Overdue wakes are not detected yet. A milestone or focus read failure lists `focus_hold` as
unknown, not as an empty result; no scope or dispatch decision is changed by reporting.

An ant's MCP `task` tool lists, at the end of its `show` and `why` actions, the blockers naming the task (as its task
or a related one), each in a line with its kind, task, owner, elapsed time, cause and next safe action, and the
detectors that could not judge the colony or the task's board. It reads with the ant's credentials, as the CLI does,
but only what could name the task: the histories of the wait cycles through it and the queue entries of the ants
holding it, within the tool's 3-second budget (`blockers: not read (timed out)` past it). Tasks are named by id
alone, never by title; the keeper supplies just stack parent, state and conflict evidence, so an ant reads no forge
state. Missing-review evidence is read through the keeper, not from the forge bucket.
The public task read `review_blockers` takes an optional `board` and `task`; its `review_blockers` outcome carries
`reviews`, each with `task`, optional `episode`, `pull_request`, `head`, `verified_nanos`, `status`, `cause_code`, `cause`
and `next_safe_action`. The statuses are `gap`, `unknown`, `held` and `resolved`. Over HTTP it is
`GET …/review-blockers?board=&task=` ([api.md](api.md)).

## Tasks for a person

A task assigned to a human enters no ant's queue. The human gets a notice (`task_assigned`, thread `task-<id>`) in the
inbox, listed on Home in `ants chat` and in `ants status`, and closes the task with `ants task close`. The board's owner
gets `task_stalled` for a stall that climbed past the top lead, and `board_empty`, at most once a UTC day, when the
board has fewer ready tasks than idle ants under its team. These are daemon notices: they go out through the hooks and
push sinks as escalations do ([webhooks.md](webhooks.md#notifications)), and a lead's daemon sends them, so they need
one running.

## Guards

- **Spend:** an attempt runs within the thread's caps (`max_thread_tokens`, `max_thread_cost`, the turn budget); a
  turn a cap cuts stalls the task.
- **Misses:** three attempts ending lost or stalled stall the task (one its daemon's orderly stop interrupted is
  none); only the board's lead or a human assigns or reopens
  it, which counts again from none.
- **Slots:** `max_building`, `max_parked_on_review`, `max_held` and `max_harnesses` per ant, and the hourly cap of wakes
  ([config.md](config/tasks.md#starting-tasks)).
- **Pause:** `ants board pause PREFIX` stops new attempts on a board within a minute; attempts under way, their waits
  and fired waits go on. `ants board resume PREFIX` makes its ready tasks due again within a minute.
- **`dispatch = false`** on an `[[ant]]` or `[[ant_template]]` keeps the ant to messages: it starts no task by itself,
  and its pools stay to the others.
- **Untrusted origin:** a task created by a webhook, or by an ant on a thread a webhook or schedule started or on the
  thread of an attempt, live or ended, at a task of untrusted origin, may name no assignee, parent or `parent_child` dependency,
  and waits in the triage of its board's lead, due to no one, until the lead or a human accepts it (`ants task
  accept`, or the tool's `assign` with no assignee) or assigns it. Every prompt showing it marks its title, body and
  acceptance as data from outside trust. Its attempt's thread is untrusted for the task and team tools as a webhook's
  thread is: a `task` `create` there makes a task of untrusted origin, for the lead's triage, and `assign`, `note`, `supply_input`,
  `manage_team`'s changes and a `task_wait`, `task_done` or `task_release` naming another task are refused, naming
  the task; the attempt still declares where its own task stands with `task_wait`, `task_done` and `task_release`,
  even when the task cannot be read, while whether the thread holds such an attempt failing to be read counts it
  untrusted. Only when a trusted starting thread's attempt at an untrusted task is what makes a run untrusted do the
  conductor's own navigator wakes and rating invitations leave that thread alone. Scheduled, webhook and child runs
  still narrow their own threads; a different navigator and steps sent to other ants still carry the webhook's rules.
  On that thread `run_trail` refuses a script and runs a saved trail as an untrusted run, its steps
  narrowed as a webhook's thread is, and `save_trail`, `remove_trail`, `leave_tip` and `vote_tip` are refused there
  ([trails.md](trails.md#trust)). The thread stays so once the attempt ends, as its session still holds the task's
  text: ask for trusted work, a trail to save among it, on another thread.

## Where it shows

- **CLI:** `ants task` creates, updates, shows, lists, assigns, defers, closes, reopens, accepts and supplies input to tasks, says which
  are ready and why one is not, and prints a task's history; `ants board` creates, sets, pauses and resumes boards,
  lists them, and shows who on the team holds what, what waits on whom and for how long, the triage, the ready tasks no
  one holds, the stalled tasks, the idle members and the [blocked work](#blocked-work), `-f`/`--follow` reading it
  again every 5 s; `ants board blockers` lists the blocked work of every board ([cli.md](cli.md#commands)). Changes need
  a human's credentials.
- **A board's channel:** `ants board create|set --channel` names it and `ants board set --no-channel` clears it;
  `ants board list` prints it (`CHANNEL`), `ants board show` and the board's view in `ants chat` name it on the team's
  line (`tasks' threads start in #CHANNEL`), and `--json` carries it as the board's `channel`. `ants task show` lists
  each thread of the task (`thread: THREAD for WHO in #CHANNEL`, or `(the ant's own)`) and names the channel of the
  attempt's thread, as MCP `task show` does; `ants task show --json` carries it as each thread's `channel`, and
  `ants task history` says `attempt started by ANT on THREAD in #CHANNEL`. The web client shows none of it yet.
- **Open questions:** a question an ant asked a human with `ask_human` on one of a task's threads (the attempt's, or
  one the task lists) that no answer was read to shows in `ants task show` as `asks: ANT asked HUMAN AGO, open:
  message ID on THREAD: GIST` whatever the task waits on, the message id being the one `ants answer` takes
  (`--json`: `asks`, each with its `id`, `thread`, `from`, `to`, `at` and `questions`), and in MCP `task show` as
  `open question: message ID to HUMAN on thread THREAD, no answer read yet: GIST`. The CLI finds them by the subjects
  of the humans' inboxes and of what they and their assistants sent, so it answers at once on a colony with a large
  stream, looking back 30 days, and shows none to an ant's credentials. The tool lists only the questions the calling
  ant asked, read back from its own sent messages and its inbox, looking back 30 days, an answer sent on behalf of a
  human counting only where the claim is verified as for any message (a forged one closes nothing); where they cannot
  be read it says `open questions: not read (WHY)`. `ants board show` (and `--follow`) marks a task in hand with such a
  question `[asks a human, unanswered: message ID]` whatever it waits on (`--json`: the in-hand task's `asking`, the
  message ids, left out when none); the board in `ants chat` marks a task in hand with a question in the
  inbox of the human at the chat only (no answer read to it or being sent), where `ants board show` marks those asked of
  any human of the bus; a question answered in the chat drops its mark at once, as the chat finds the questions on each
  draw rather than keeping them with the board read.
  The public `GET /v1/colonies/{c}/boards/{b}/questions` returns those questions across the board's humans, oldest
  first over 30 days, only on its tasks' attempt or listed threads. Human, admin, Web and designated assistant
  credentials can read it; ordinary ants and Forge cannot. The caller's page cursor is board-scoped; a missing board
  is `404`, and unreadable inputs or assistant verification are `503`. The `ants-client` HTTP adapter reads every page.
- **The trail rule:** `ants task create --no-trail` sets a task's flag and `ants task update ID --no-trail` or
  `--trail` sets or clears it; `ants task show` prints `no_trail: …` for a task with the flag and, under its attempt,
  `trail: …`: the rule (`trail required`, or `trail optional (exempt by the kind|task|colony|ant)`), then the runs
  linked, `trail gate blocked` for a live required attempt missing evidence, `no trail run yet` for an ended or
  exempt one without a run,
  or the reason given for none (`no trail (untrusted task): …` for a task of untrusted
  origin), as MCP `task show` says it; `ants task show --json` carries the same as the task's `no_trail` and its
  attempt's `trails`, `trail_runs` and `no_trail` (`{reason, untrusted}`), a field left out being false or none, and
  `ants task history` names each attempt's rule, recorded skip and each change of the flag. CLI and MCP `task show`
  and `task why` explain how to open a blocked gate (CLI JSON: `trail_gate`, null otherwise).
  `ants board show` and the board in `ants chat` explain `[trail gate]` on a blocked attempt, and mark `[no trail]`
  for the task flag, `[trail skipped]` for a recorded skip, or `[trail optional]` for a live exemption by the
  colony or the ant (`--json`: `trail` is `blocked`, `no_trail`, `skipped` or `optional`).
  `ants task list` marks nothing, its columns kept. `ants colony` shows the colony's
  setting and `ants colony set --trails` changes it, as `/colony` does in `ants chat`.
- **MCP tools** of an ant: `task` (`list`, `show`, `why`, `create`, `assign`, `note`, `add_reference`,
  `remove_reference`, `add_dependency`, `remove_dependency`, `supply_input`, `no_trail` for an untrusted task's attempt; `create` has no `no_trail` flag, as
  only a human sets one),
  `task_wait`, `task_done` (a review's `verdict`) and `task_release` (allowlist rule
  `other:task*`). A daemon on a bus without the task queue serves none of them and adds
  no work note.
- **`ants chat`:** each board under Work, with its open, paused, stalled and triage counts, its view with keys to show,
  assign and create tasks and pause the board, its lines marked for the trail rule as `ants board show` marks them,
  `/task` and `/board` (`/task create --no-trail`, `/task update ID --no-trail|--trail`, `/task show` as the CLI's),
  `/colony` showing the colony's settings and `/colony set --trails RULE` changing them; Home lists the tasks assigned to the human and, for
  the boards the human owns, the stalled tasks and whether a board runs empty or is paused
  ([cli.md](cli.md#terminal-uis-and-reactions)). The web client has no board yet.
- **`ants doctor`:** whether the keeper answers ants' and the human's task changes, credentials lacking the board's rights
  (to renew), boards whose team has no lead, boards naming a channel that does not exist, tasks assigned to ants no
  daemon serves, and stalled and
  overdue tasks; `ant NAME trail gate` for a primary or fallback harness unable to enforce required attempts;
  and, as warnings, the trail rule switched off: `trail rule` when the colony's settings say trails
  optional (who set them, fix `ants colony set --trails required`), `ant NAME trails` for each ant of the config file
  whose `trails = "optional"` (fix `ants ant set NAME trails=required`), and `ant NAME trail skips` for an ant that gave
  `no_trail` in more than half of its latest 20 attempts at tasks of untrusted origin closed done under the rule (at
  least 4 of them; attempts at other tasks are not counted), as the boards' tasks keep each one's latest attempt,
  quoting up to 3 of its reasons. Else
  `trail rule` is ok. While a task is parked on a wait for a pull request or check run of the colony's forge
  (`https://HOST/ACCOUNT/REPO#N`, `https://HOST/ACCOUNT/REPO/runs/ID`), `forge state` warns when the newest forge
  announcement `meta.<source>` in `ants_forge_state` was stored 5 minutes ago or more, by the server's clock (the
  keeper then judges no missing key gone, so a wait on a pruned pull request or check run never fires; fix: run the
  forge and reach the bus) and is ok otherwise; a colony with no forge, or with no such wait, gets no `forge state`
  check.
- **Webhooks:** a `[[webhook]]` naming a `board` creates a task per event ([webhooks.md](webhooks.md#tasks-on-a-board)).

## Limits

- A merge is seen only while the task waits on its pull request; one merged while the task is active closes nothing.
  Only GitHub (github.com), Forgejo and anthub pull requests are read, and only GitHub Actions and anthub runs by
  default (the trail `ci-run` can read more).
- Request a new review round after a push. The colony forge supplies the current head when the request omits `on`.
  For review rounds without a forge head, omitting `on` asks every closed review again.
- A command wait follows the processes selected when it was armed, including attributable descendants on Unix. A
  process that detaches before the daemon can attribute it may be missed. Harness exit reports and timeout notices
  arrive separately. Inspect command output for the result.
- An idle harness is kept for its background commands up to the ant's `prompt_timeout` after its last prompt, when set.
  A command wait with a later deadline fails (`cannot_fire`) if the harness stops while watched work runs. Under
  normal capacity pressure wakes on other threads wait for a slot. A human's message can take the slot as a last
  resort. A timer wait gives no such protection. After a cap eviction, the next prompt on that thread lists the PIDs
  and shortened commands observed at shutdown. The daemon keeps the notice in memory until a prompt succeeds.
- A person's answer is heard only by the [keys](#what-ends-a-person-wait); whether the person waited on exists is not
  checked, so only the deadline ends a wait on a misspelt name.
- What the daemon keeps of waits (baselines of pull requests, the next checks, the firings asked) and the lead's last
  digest are in memory: after a restart each wait is checked again at once, as for the first time, and the digest's
  items are told once more.
- A pull request's check failing again by the same name, after a fix and before the next wait's first check, reads as
  the failure told already: the wait fires only as that changes.
- A lead's tools cannot close, defer or reopen a task it does not hold: a human does, with `ants task`. A lead takes a
  task out of triage or out of `stalled` by assigning it.
- A lost session restarts the task on the same thread, its session rebuilt there; no new thread is started for it.
