# Tasks

The task board assigns work to ants and starts it without anyone chasing it. A board holds the tasks of one project;
each task is assigned to an ant, a team, a human or no one, and the daemons start an ant's tasks by themselves, with no
model polling. Every turn on a task ends by saying where it stands, and a waiting task wakes when its wait ends: ants
keeps the state of the work, the model does the work (docs/tasks.md).

The board exists because work stalled wherever no message was sent, and the owner chased work by hand. It replaces the
external tracker's claims, leases, heartbeats and pull request watching for the ants that use it (quang, 2026-12-01,
ants-h38qy).

Users: humans own boards and act on their tasks; leads triage and route; ants work their tasks and file what they
discover. Teams are in [colony.md](colony.md), channels in [messaging.md](messaging.md), trails in
[trails.md](trails.md), views in [clients.md](clients.md). An ant keeps no private task list beside the board: work
it gives itself is a board task assigned to itself (quang, 2026-12-10, ants-lxj).

## Boards

A board is the work of one project under a short prefix. It belongs to a team, whose lead triages it, and answers to a
human owner. Only humans create, change, pause and resume boards. A board may carry a review policy and may name a
channel for its tasks' threads. A board with no lead on its team or any team above it gets no clocks, stalls, digest or
notices, and `ants doctor` warns of it. Pausing a board stops new attempts on it; attempts under way and their waits go
on (docs/tasks.md#the-model).

## Tasks

A task has a title, a body, an acceptance saying what must hold for it to be done, a kind (`task`, `bug`, `review`,
`decision`, `epic`), a priority from 0 (most urgent) to 4, an area, an assignee and dependencies (quang, 2026-12-01,
ants-h38qy). The area names the kind of work and decides which ants may pull the task from a pool.

- **Ready.** A task is ready when it is open (or its deferral has passed), no blocker or child is open and it is neither
  in triage nor stalled; `ants task why` names every reason it is not (docs/tasks.md#the-model).
- **History.** Every change is kept without expiry; `ants task history` shows it (docs/tasks.md#the-model).
- **References.** A task keeps labeled HTTPS links, such as a design doc or a spec, apart from its body. Ants stores
  only the link: it never fetches the content, and the link grants no access to it (ants-r0ilb.52).

## Dependencies

A task may be blocked by other tasks and related to others, on its own board or any other. Work one team needs from
another lives on the boards, not in messages: the team that needs it files a task on the other team's board and blocks
its own task by that one (quang, 2026-12-10, ants-0tb).

- **Changed at any time.** Blockers and related tasks are added and removed after a task is created, not only when it
  is, by whoever may change the task (see [Who may change what](#who-may-change-what)): an ant with its task tool, a
  human with the CLI. A dependency found in the middle of the work is recorded on the board, not kept as a `task_wait`
  alone (quang, 2026-12-10, ants-0tb).
- **Seen from both sides.** A task shows the tasks that block it and the tasks it blocks, on every board, so the team
  doing the work sees who waits on it (quang, 2026-12-10, ants-0tb).
- **Across boards as within one.** Closing a blocker makes its dependents ready, and ends the `task` waits on it,
  whichever board each is on (quang, 2026-12-10, ants-0tb).

## Who may change what

- **A human** changes any task (docs/tasks.md#who-may-change-what).
- **The lead** of the board's team, or of any team above it, assigns any task of the board, takes it out of triage and
  out of `stalled`. Closing, deferring or reopening a task the lead does not hold is a human's act (ants-r0ilb.5;
  docs/tasks.md#who-may-change-what).
- **An ant** changes its own tasks, those assigned to it or created by it. It creates tasks unassigned, for itself, or
  as a request to another ant, and children only under its own tasks; it assigns none to a team or a human. The ant a
  request is assigned to may release it, with a reason, back to the requester's lead (ants-r0ilb.5).
- **A webhook** that names a board only creates tasks there, always of untrusted origin.

Rules that span tasks (assignment rights, dependency cycles, the ready order) are checked together before any change is
stored, so two changes at once cannot break them (quang, 2026-12-01, ants-h38qy, C1).

## Assignment and pools

A task assigned to an ant is due to that ant. A task assigned to a team, or unassigned, goes to the pool of the board's
team, and an idle ant under that team pulls it when one of its capabilities names the task's area; the first to start
wins, so work ants discover need not wait on the lead (quang, 2026-12-01, ants-h38qy, C2). A pool task with no area is
pulled by no one, and the lead's digest names it (docs/tasks.md).

A task assigned to an ant stays that ant's unless the assignment is marked recoverable, by whoever may assign the task,
with the assignment or later (quang, 2026-12-15, ants-r5l; ants #244, #258):

- **Back to the pool once.** A recoverable task that is ready and not started by the end of its assigned clock, while
  its ant is held, busy at capacity or served by no daemon, goes back to the pool of the board's team once, and an ant
  pulls it by its area as any pool task, under the same capability, trail and capacity rules. The task's history
  records the move and why. A fallback harness of the same ant comes first
  ([Starting work without a model](#starting-work-without-a-model)), and if the ant starts the task first, it stays.
- **What never moves.** A task with a live attempt, an assignment not marked recoverable, a task assigned to a human, a
  review or a decision (their assignee was chosen for independence or authority), a task on a paused board, and a task
  a milestone's focus holds, whose clock does not run.
- **No one to take it.** A recoverable task with no area, or that no ant pulls, stalls on its pool clock and reaches
  the lead as any pool task ([Stalls and the lead's digest](#stalls-and-the-leads-digest)).

## Starting work without a model

Each ant's daemon starts an attempt when the ant has a free slot and something is due: first a fired wait, then a
review, then a new task. An ant builds one task at a time (`max_building`, default 1), with fired waits and reviews
beside it and at most three tasks parked on review (`max_parked_on_review`); a parked task frees its slot (quang,
2026-12-01, ants-h38qy, C6).

An opt-in cap, `max_held`, bounds the tasks an ant holds so that it lands its work before taking more: with that many
tasks not closed, running or parked on any wait (a task with a pull request until the pull request merges), the ant
starts no new task. Fired waits and reviews still start at the cap, and pool tasks stay to the other ants. Unset, there
is no cap. It can be set at the top level, on a template, or for an ant added from a template (quang, 2026-12-11,
ants-x5w).

- **No deadlock on its own work.** At the cap, a ready task of the ant's own that one of its parked tasks waits on
  still starts, so a held task never waits forever on a task the cap keeps back. The board and the lead's digest do not
  call the ant at its cap while such a task is due. Every other parked task keeps counting, and no priority passes the
  cap (quang, 2026-12-16, ants-qsn).
- **Making room.** A lead or a human moves a parked task to another ant without its holder releasing it (planned;
  quang, 2026-12-16, ants-j03).

Nothing starts for an ant that is paused, set to `dispatch = false` (messages only) or waiting out a rate limit, nor on
a paused board, whatever its fallbacks. An ant whose own harness is signed out, out of quota or failing to start is held
only while no fallback can take the task: a fallback that is up, not passed over, and able to enforce the attempt's
trail gate when the task requires one starts the attempt instead (quang, 2026-12-11, ants-ygv). So is an ant whose model
is not available (planned; quang, 2026-12-14, ants-p0n, ants-g15). While an ant is held, its pool tasks stay open to the
others, and what is due to it starts once the hold ends (ants-r0ilb.22). A restart, a lost wake or a dead letter loses
no task (ants-r0ilb.22; docs/tasks.md#the-model).

An ant that has reached a daily spending cap, its own or the one its template's ants share ([ants.md](ants.md#budgets)),
starts no new attempt until the cap renews at 00:00 UTC or is raised, whatever its fallbacks (planned; quang,
2026-12-24, ants-2mn):

- **A live attempt resumes by itself.** Its fired wait stays queued while the cap holds and wakes it once, after the cap
  renews, with no one nudging it (planned; quang, 2026-12-24, ants-2mn).
- **The cap shows as the reason.** `ants task why`, the board, the lead's digest and `ants doctor` name it as they do a
  rate limit, and the ant is not offered to the lead as idle. A recoverable task not started by the end of its assigned
  clock goes back to the pool, as under any hold; any other assignment stalls past that clock as usual, the digest
  saying why (planned; quang, 2026-12-24, ants-2mn).

While a board focuses on a milestone, the new task a slot takes is the first by the milestone's order, and a task the
focus holds back says why ([Milestones](#milestones); planned, ants-nu3).

### A board's channel

A human may set a board's channel. A task's thread then starts there, with a post that wakes no one (quang, 2026-12-08,
ants-9usie).

- **A thread keeps its channel.** Changing the channel affects only threads started afterward (quang, 2026-12-08,
  ants-9usie, C1).
- **Membership follows the work.** An ant working a task there is added to the channel (quang, 2026-12-08, ants-9usie,
  C2).
- **Unaddressed posts reach the worker**, not the messenger's triage (quang, 2026-12-08, ants-9usie, C3).
- **Fallback.** When the channel is missing or the ant cannot be added, the thread is an ordinary one and the task says
  why (quang, 2026-12-08, ants-9usie).

## Milestones

A milestone is a planning goal that directs what ants pick up: a versioned release, a migration or an initiative.
Boards plan several and focus on one at a time, and the daemons start the focused milestone's work first, so ants
build toward one goal without a human ordering each task (quang, 2026-12-14, ants-nu3). Milestones are planned
(ants-nu3); a board with no active milestone keeps every rule above unchanged (quang, 2026-12-14, ants-nu3).

### Goals, epics, tasks and releases

- **A milestone** is the goal: a name, a scope of tasks, a lifecycle and the boards taking part. It is not a task, and
  no ant works it as one (quang, 2026-12-14, ants-nu3).
- **An epic** groups related tasks and can span milestones through its tasks: each of its tasks is scoped on its own
  (quang, 2026-12-14, ants-nu3).
- **A task** stays on its home board whatever milestone it is in, and is in the scope of one milestone at most, so a
  shared view counts it once and carrying it forward moves it (quang, 2026-12-14, ants-nu3).
- **A release** is a deliverable a project publishes on its own, such as ants, anthub or ants-web at a version. A
  milestone has a human-readable name and, optionally, a release version for each participating board, distinct from
  the others' (`--release-version`, as `--version` stays the CLI's own version). A milestone naming a release version
  takes the release path of [its lifecycle](#lifecycle); one naming none, such as a migration or an initiative, takes
  the shorter one. Setting a release version, a candidate or a sign-off never tags, publishes or deploys anything
  (quang, 2026-12-14, ants-nu3).

### One milestone across boards

- **One identity.** A milestone has one stable identity, scope and lifecycle, whether one board holds it or several
  share it. A shared one names its participating boards, the local owner of each, each board's release version if
  any, and the dependencies between their tasks, recorded on the boards as any other blocker
  ([Dependencies](#dependencies)) (quang, 2026-12-14, ants-nu3). Boards of one colony share milestones; nothing
  crosses colonies ([product.md](product.md#out-of-scope-and-why)).
- **Who acts for a board.** The board's lead, a lead above it, or a human plans, scopes, activates, freezes, grants
  exceptions to, records and signs off candidates for, and completes a milestone on that board, and accepts, declines or
  leaves a shared one for it; a shared milestone's owner, a lead or human of the board that created it, drives its
  lifecycle (quang, 2026-12-14, ants-nu3, ants-nu3.1). Scoping a task in or out of a milestone, or marking it a blocker,
  is an act for the task's own board, so an ant does not scope its own tasks and a lead of another board scopes none; no
  one scopes, starts or assigns a board's tasks through a milestone that the board did not accept, and an act by anyone
  else is refused, naming the rule (quang, 2026-12-14, ants-nu3, ants-nu3.1).
- **Declining and leaving.** A board may decline, or leave once it accepted. Leaving removes its tasks from the scope
  by the [removal rules](#removing-work-from-a-milestone), touching no attempt under way (quang, 2026-12-14,
  ants-nu3).
- **One focus per board.** A board has several planned milestones and at most one active (quang, 2026-12-14, ants-nu3).
  A shared milestone activated while a participating board focuses on another activates on the other boards; that board
  keeps its focus, which alone orders its dispatch, and shows the milestone pending until it switches or declines.
  Switching leaves the old focus unfocused on that board alone, its work under way untouched; a shared old focus stays
  active on the other boards. A board's focus never changes silently (quang, 2026-12-14, ants-nu3, ants-nu3.1).
- **Focus is local, the lifecycle shared.** A board's focus says only which milestone orders its dispatch. The
  milestone's state, from activation to complete, is the milestone's own, and switching focus away and back changes
  none of it: the original commitment of the first activation, freeze approvals and exceptions, and candidates with
  their decisions all stay, and a board's tasks in a frozen milestone leave its scope only by the
  [removal rules](#removing-work-from-a-milestone), with their approval, whichever milestone the board focuses on.
- **No cycles.** A dependency that would close a cycle across boards is refused, naming the path, as within one board
  ([Who may change what](#who-may-change-what); quang, 2026-12-14, ants-nu3); a task of the path the asker cannot read
  is shown by its board alone, as below.
- **Tasks a viewer cannot read.** Every member of a colony reads every board today, its web devices included: no board
  is hidden from some members (quang, 2026-12-16, ants-7mc). A viewer whose credentials cannot read a task's board sees
  that task counted by its board and state, and as blocking the tasks it can read, never its id, title, body or
  assignee, so readiness still adds up and nothing private shows (quang, 2026-12-14, ants-nu3, ants-nu3.1).

### Lifecycle

A release milestone goes from planning to active, feature freeze, release candidate and complete; a milestone that is
no release goes from planning to active and complete (quang, 2026-12-14, ants-nu3, ants-nu3.1).

- **Planning.** Scope is set and changed freely; nothing is held or ordered by it.
- **Active.** The board's focus: its dispatch follows [the order below](#starting-work-with-a-focus). The scope at the
  first activation is the milestone's original commitment, never reset. Activation cancels no attempt and starts nothing
  twice (quang, 2026-12-14, ants-nu3).
- **Feature freeze.** Bugs can start in any milestone or none, including during the release candidate stage
  (quang, 2026-12-20, ants-x6s). Reviews of the milestone's tasks, P0 work, reviews of P0 work, fired waits and
  attempts under way continue as [below](#starting-work-with-a-focus). Other new starts need a recorded exception
  naming the task, who granted it and why. The freeze holds even with spillover and backlog on. A milestone's
  freeze protects its scope on every board, including boards focused elsewhere (quang, 2026-12-14, ants-nu3,
  ants-nu3.1).
- **Release candidate.** Each board with a release version records its candidate, a version and a commit; the
  freeze's rules hold on, a fix found on the candidate being a bug of the milestone (quang, 2026-12-14, ants-nu3,
  ants-nu3.1). Verification and sign-off name the candidate they are of, its version and commit: recording another
  candidate voids both, as one candidate's sign-off never vouches for another (quang, 2026-12-14, ants-nu3).
- **Complete.** A milestone completes once no task open in its scope is left, each carried over or removed, and then
  every participating board is [ready](#readiness), pending ones included, readiness being checked after the last
  carryover. Carryover and removal are changes of scope: on a board with a release version they come before the final
  verification and sign-off of its candidate, since made after them they void its readiness. Unfinished work moves
  forward by an explicit carryover, each task to a named planned milestone or to the backlog, in bulk or one by one; no
  task is marked done by it, and its history stays whole. Tasks closed failed are listed as not delivered (quang,
  2026-12-14, ants-nu3, ants-nu3.1).
- **Auditable.** Every change of scope, consent, focus, state, exception, candidate and carryover is kept in the log
  without expiry, with who made it, when and why (quang, 2026-12-14, ants-nu3).

### Starting work with a focus

A slot is filled as [above](#starting-work-without-a-model), with the focus ordering what is due. Fired waits, attempts
under way, review independence, the trail rule and every slot and capacity limit hold unchanged; within each rank,
tasks come by priority, then age, then id (quang, 2026-12-14, ants-nu3).

| Due to the ant | Active focus | Frozen, or candidate | `ants task why` when held |
| -------------- | ------------ | -------------------- | ------------------------- |
| A fired wait | Starts first, whatever its milestone | The same | never held by a focus |
| An attempt under way | Goes on: activation, switching focus, freeze, removal, carryover and completion cancel none and start none twice | The same | — |
| A review | After fired waits, ahead of new tasks, in its review slots, in or out of the milestone ([Reviews](#reviews-and-rulings)) | Reviews of the milestone's tasks, of P0 work, of tasks an exception names and of attempts started before the freeze, at the same place | `frozen`, naming the milestone |
| A P0 task | First among new tasks, in any milestone or none | The same | — |
| 1. A milestone blocker, or an open prerequisite of one, on any board | Next. A prerequisite on a participating board that has switched to the milestone ranks so on its home board; on a pending board, or one not taking part, it keeps that board's own order, and its dependent names what it waits on | Only a bug or an exception | names the open prerequisite it waits on and its board; `frozen` |
| 2. Another task in the milestone's scope | Next | Only a bug or an exception | `frozen`, naming the milestone |
| 3. A task of another milestone this board does not focus on, planned or pending (spillover) | Bugs always pass focus. Other tasks need spillover on and permission under their own milestone's rules | Bugs only | `spillover off`, or `frozen`, naming the milestone that holds it |
| 4. A task in no milestone (backlog) | Bugs always pass focus. Other tasks need backlog on | Bugs only | `backlog off`, or `frozen` |
| Anything, with no active milestone | Today's order, unchanged | — | as today |

- **Bugs pass focus at their usual rank.** A task of kind `bug` can start with both settings off, even after a
  focus switch, at feature freeze or during a release candidate. The fix keeps its priority and scope. Do not
  relabel features as bugs. Dependencies, deferrals, triage, access and capacity still apply. The board and
  `ants task why` show the same rank or remaining obstacle as dispatch, never a focus hold for a bug (quang,
  2026-12-20, ants-x6s).
- **Blockers.** A milestone's blockers are the scoped tasks marked as its must-haves; they and their open
  prerequisites, transitively and on any board, rank first after P0. A task's prerequisites are what keeps it from
  being [ready](#tasks): its open blockers and its open children. Other scoped tasks may carry over (quang,
  2026-12-14, ants-nu3, ants-nu3.1).
- **Reviews follow their task.** A review is in its task's milestone: frozen or not with it, and never counted apart
  in the milestone's progress. An attempt started before the freeze goes on, its reviews included (quang, 2026-12-14,
  ants-nu3, ants-nu3.1).
- **Spillover and backlog** are two settings of each board, both off until the board opts in to either, separately
  (quang, 2026-12-14, ants-nu3, ants-nu3.1).
- **Idle capacity explained.** An ant a focus leaves idle beside held work is not a fault: `why` on each held task
  names the focus and what holds it (spillover off, backlog off, frozen), so the idle capacity is explained where the
  work is (quang, 2026-12-14, ants-nu3, ants-nu3.1).
- **A hold is no stall.** A task the focus holds is not yet due: its assigned or pool clock does not run, it neither
  stalls nor climbs to a lead, and the digest does not name it as a pool task no idle member pulled. Once the hold
  lifts, by the board's setting, the focus or the milestone's state, its clock starts afresh, after a restart too, and
  it starts as any ready task (quang, 2026-12-14, ants-nu3, ants-nu3.1). The deadlines of waits are untouched.

### Removing work from a milestone

Removing work changes the plan, nothing else: it never deletes commits, closes a task or proves code is left out of a
release (quang, 2026-12-14, ants-nu3). ants reads no repository and calls no forge ([principle
7](README.md#principles)): what it knows of code is what its task log and links record, the state a forge supplies
to ants and what one who acts for the board attests; anything else shows as unknown, never guessed from times. Before a
removal applies, it shows the tasks, dependencies and linked pull requests it affects and, for each board, its target
and the evidence on it (quang, 2026-12-14, ants-nu3, ants-nu3.3.2):

- **The target.** A board's target is its repository and branch or, once recorded, its candidate's version and commit,
  set by one who acts for the board; each piece of evidence names the target it is of and when it was observed (quang,
  2026-12-14, ants-nu3.3.2).
- **Three kinds of evidence, shown apart.** *Landed*: the pull request landed, with the commit its landing made (for a
  squash, that commit, not the pull request's head), from the links and the forge's state; it names the repository
  the pull request landed in and its branch when the forge's state gives it, else the branch shows as unknown, and
  it still shows beside a candidate once one is recorded. *Contained*: that commit is in the target's history, known
  only from an attestation by one who acts for the board. *Verified in the candidate*: the candidate's
  [verification](#lifecycle) names the work. Containment or verification of a target other than the board's current one,
  evidence out of date, or an attestation by anyone else shows as unknown, as does any evidence on a board the viewer
  cannot read, with no detail (quang, 2026-12-14, ants-nu3, ants-nu3.3.2).
- **Nothing shows code left out.** Containment is history, not contents: a later revert can undo contained code and a
  cherry-pick can carry code with no containment, so neither a missing containment, a revert nor a disarm proves code
  left out; only the candidate's verification speaks to what it holds (quang, 2026-12-14, ants-nu3, ants-nu3.3.2).
- **The approval covers the preview shown.** When anything the preview showed changes before the removal applies, such
  as a linked pull request's state or head, a dependency, a target or the candidate, the removal is refused and the
  preview shown again for a new approval (quang, 2026-12-14, ants-nu3.3.2).

| The work removed | What removal does | Choices |
| ---------------- | ----------------- | ------- |
| Not started | Moves to the backlog or another milestone | — |
| Under way | Its attempt finishes or parks safely, its branch and progress kept, and it leaves the scope | as not started |
| With an open pull request | The pull request stays open. When exclusion is asked for, the removal shows disarming its automatic merge as left to do on the forge, by those allowed there, until resolved, as below; ants checks from its links and the forge's state that it did not merge meanwhile, and shows what it cannot observe, such as whether a merge is armed, as unknown | as not started |
| Merged, or in a candidate | Warns the code may still ship | remove from the scope only; create revert tasks; create a task disabling the feature; cancel. Nothing reverts by itself, and disabling a feature is never said to remove its code |

- **After freeze.** Any reduction of scope needs an explicit approval by one who acts for the board; on a board with
  a pinned candidate it needs a recorded decision, and a removal or change recorded on that board after its
  candidate voids the candidate's readiness until it is rebuilt, recorded and verified again (quang, 2026-12-14,
  ants-nu3).
- **A blocker removed** stops being a must-have by that removal, under the same approval.
- **Resolving a disarm.** One who acts for the task's board resolves a disarm left to do by recording either an
  observation, that pull request at that head seen disarmed on the forge, or an accepted risk, each with who, when and
  why; views show the two apart, and neither proves the code left out (quang, 2026-12-14, ants-nu3.3.2).
- **Watched until closed or landed.** After a removal, ants watches its linked pull requests, by their links and the
  forge's state, until each closes or lands. A re-arm or a new head seen on one makes its disarm left to do again; a
  pull request first linked to the removed task later, before the milestone completes, joins the watch, its disarm left
  to do when exclusion was asked, while one linked after completion, as when the task is worked in a later milestone, is
  that milestone's alone. A watched pull request landing late is shown with the choices for merged work and voids its
  board's candidate readiness; landing after the milestone completes, it warns on the milestone without reopening it
  (quang, 2026-12-14, ants-nu3.3.2).
- **The record.** Each removal keeps who, when, why, the decision and the approval, and readiness and dependencies are
  counted again on every board (quang, 2026-12-14, ants-nu3).
- **The original commitment stays.** Views show the work originally committed, added, completed, removed and carried
  over apart, and removing unfinished work never raises completion against the original commitment (quang,
  2026-12-14, ants-nu3).

### Readiness

A board is ready for a milestone when every blocker it holds is done and none of them waits on reviews or on a result
pull request not landed, and, on a board with a release version, when its current candidate is verified and signed off;
the milestone is ready when every participating board is, pending ones included. Recording a new candidate, or a
removal, carryover or other change recorded on the board after its candidate, makes its board, and so the milestone, not
ready until the current candidate is verified and signed off. Progress counts each task once, on its home board, and the
overall count is the boards' counts added, so the local and the overall readiness agree (quang, 2026-12-14, ants-nu3).

- **Failed.** A scoped task closed failed is not delivered: its dependents become ready as today, as a closed blocker
  blocks nothing, but a blocker closed failed keeps its board not ready until it is reopened, replaced in the scope, or
  [removed](#removing-work-from-a-milestone).
- **Moved.** A task moved to another milestone leaves this one's count and enters the other's, recorded on both; it
  never changes board.
- **Duplicated.** A task closed as a duplicate names the original; its dependents and its milestone follow the original,
  counted once, on the original's home board (quang, 2026-12-14, ants-nu3.1). When the original is in another milestone,
  or on a board not taking part, it stays where it is, and the duplicate leaves this milestone by the [removal
  rules](#removing-work-from-a-milestone), with their approval after freeze, a blocker's mark with it; an original in no
  milestone, on a participating board, joins the scope in the duplicate's place, as a blocker if the duplicate was one;
  an original already in this milestone is counted once and takes the duplicate's blocker mark, so a must-have is never
  lost to a duplicate. What moves to the original, its scope or a mark, is an act for the original's board: when the one
  closing does not act for it, the close is refused, naming the rule, until one who does acts, or the blocker is
  [removed](#removing-work-from-a-milestone) instead. A close as duplicate is refused when its original is itself, or a
  duplicate of it, or when moving its dependents to the original would close a cycle, naming the path.
- **Unreadable to the viewer.** Counted as [above](#one-milestone-across-boards), with no detail.

### Example: one milestone across ants, anthub and ants-web

Milestone "Sign-up on the host" is created on board ants by its lead, with boards hub and web invited, release
versions ants 0.9, anthub 1.4 and ants-web 0.6; each board's lead accepts. Board web already focuses on "Messages
first": the new milestone activates on ants and hub and shows pending on web, whose ants keep working "Messages first",
until web's lead switches, leaving "Messages first" unfocused on web, its state kept and its attempt under way
continuing.

hub's blocker "pair a terminal over HTTPS" is blocked by ants's task "publish the accounts records in ants-proto". On
ants, that prerequisite ranks first after P0; once it closes, hub's task is ready and hub's ants take it. The shared
view shows each task once, on its board: ants 7 of 9 done, hub 4 of 6, web 2 of 5, and 13 of 20 overall.

With spillover and backlog off, web can still start a P2 bug in "Messages first" at rank 3 and a P2 backlog bug
at rank 4. Unrelated P2 features in both places stay held. The same applies at feature freeze and during the release
candidate. Neither fix joins "Sign-up on the host" (quang, 2026-12-20, ants-x6s).

At feature freeze web has two recorded exceptions. web's lead removes a task whose pull request already merged.
Warned that it may ship, the lead removes it from the scope only, approved and recorded, and the view shows it as
removed, the original commitment unchanged. Each board records its candidate and, its
scope settled, verifies and signs it off: web first carries its two unfinished tasks to the planned "Sign-up, part two",
their history kept, none marked done, then verifies and signs off its candidate, and the milestone completes. Publishing
each release stays its project's own act.

### Rollout

Nothing changes for a board until a milestone is active on it. The existing release coordination and reliability epics
are examples a milestone can hold, not prerequisites of milestones (quang, 2026-12-14, ants-nu3).

## The turn-end rule

A turn on a thread that holds a live attempt ends by declaring where the task stands (quang, 2026-12-01, ants-h38qy):

- **`task_done`** closes the task as done, or as failed, with what was done and where.
- **`task_wait`** parks the task on something named, until a deadline, freeing the slot.
- **`task_release`** hands the task back, with the reason.

A turn that declares nothing while background commands run parks the task on them. With nothing running, the daemon
prompts the ant once more, and a second silent turn stalls the task and tells the lead (quang, 2026-12-01, ants-h38qy,
C3). A turn cut by a turn, token or spend cap stalls the task at once (ants-r0ilb.24).

A `command` wait stays armed when a harness reports a timeout. The notice reaches the thread, and the wait fires once
the watched processes and the descendants the daemon can attribute to them have exited. If the harness stops first
while that work runs, the wait fails (`cannot_fire`). The wait's deadline still applies (ants-4sn).

## Attempts

All attempts of one assignee at a task share one thread, session and worktree (docs/tasks.md#attempts).

- **Ended means ended.** An ended attempt's late writes change nothing, and a lost or interrupted one returns the task
  to `open`, its assignee kept (docs/tasks.md#attempts; quang, 2026-12-21, ants-ik7.8).
- **Misses.** Each attempt ending lost or stalled is a miss, and the third stalls the task until its lead or a human
  assigns or reopens it (ants-r0ilb.24). A miss counts the ant's failures, not its daemon's stops: an attempt cut by its
  daemon's orderly stop (a restart, an upgrade, a stop request, a config reload's drain past its grace) ends interrupted
  and is no miss, while one whose daemon crashed or was killed before its stop began, whose message was dead-lettered or
  whose session was lost still ends lost (quang, 2026-12-21, ants-ik7.8).
- **Branches.** The next attempt's wake names a branch left unpushed (ants-r0ilb.23).
- **Worktrees.** An ended attempt's worktree is removed once nothing in it would be lost, and kept and reported
  otherwise ([ants.md](ants.md#when-a-worktree-goes); quang, 2026-12-10, ants-app).

### A trail before work

Unless exempt, an attempt at a task of kind `task`, `bug`, `epic` or `review` uses a trail ([trails.md](trails.md)):
"can we make trail mandatory, with flag to optout, when an ant does something, it has to come up with the trail or use
an existing trail" (quang, 2026-12-03, ants-ck040). Decisions are exempt, as their turn is a ruling and not a build;
reviews are included (quang, 2026-12-03, ants-ck040, C5).

- **Before work.** Development tools stay blocked until the attempt has a trail run linked: "The ant must have a trail
  from either find_trail, or create its own trail, before attempting the task" (quang, 2026-12-08, ants-gloqx).
  Meanwhile the ant can still inspect the task, discover read-only, find and create trails, and call the task tools
  (ants-r0ilb.50).
- **A turn's attempt.** A task wake names its task and fence; any other turn, including a lead's digest, finds its live
  attempt by thread from the latest queue entries, not their history. A slow lookup is retried and, if still unanswered,
  waits without spending a delivery attempt or prompting without the trail gate. A named wake still checks the task's
  latest record when its queue row is missing, including before using a fallback. That record verifies that the attempt
  belongs to the ant and thread at that fence.
- **What counts.** A run started from the attempt's own thread while the attempt is live, saved or inline or from a
  goal, however it ends, as the rule asks for a trail, not a successful one (quang, 2026-12-03, ants-ck040, C6).
- **No skip by the ant.** An ant cannot exempt its own work: under a required rule its attempt links a run of a saved
  trail, of an inline script the ant writes to explore a new trail, or of `run_trail` with a goal for the trail map.
  Only a human exempts work, with the task's `--no-trail` flag, the ant's `trails` key or the colony's switch. The one
  exception, below, is an attempt at a task of untrusted origin, which records why no saved trail serves (quang,
  2026-12-10, ants-lxj). Today an ant may still record, before work, why no trail serves (`no_trail`), and that reason
  counts wherever a run does, until its planned removal (planned; quang, 2026-12-10, ants-lxj; ants-v7k).
- **Switches.** A trail is required only when the task's `no_trail` flag, the colony's setting (`ants colony set
  --trails`) and the ant's `trails` key all say so, each required by default (quang, 2026-12-03, ants-ck040, C3, C7,
  C8). The rule is fixed as the attempt starts (ants-r0ilb.34).
- **Closing.** `task_done` done checks for a linked run again, or for an untrusted attempt's recorded reason; closing
  as failed, `task_wait`, `task_release` and a human's close never need one. A merge closes the task by itself only
  when the attempt has a run linked or an untrusted attempt's reason recorded, or needs no trail (ants-r0ilb.36; quang,
  2026-12-10, ants-lxj).
- **Harnesses that cannot block tools.** An attempt needing a trail on a harness that can block no tool before it runs
  stalls with the reason, rather than working unchecked (ants-r0ilb.50). Only a harness of protocol `copilot-sdk` or
  `claude`, of protocol `codex` on Unix (Codex 0.177.4 or later, with curl; ants-d76), of protocol `antigravity` outside
  Windows (agy 1.5.27 or later; ants-mzw), or an ACP harness with a `gate` variant such as the built-in `claude`, holds
  tools back; any other, the built-in `codex` (codex-acp), `antigravity` and `copilot` over ACP included, does not
  ([docs/config.md](../config/harnesses.md#trail-gated-attempts)). The rule stays closed on them until they can enforce
  it (quang, 2026-12-10, ants-lxj).
- **Overuse.** `ants doctor` warns when the rule is off or an ant mostly skips it (ants-ved.359); once the ant's skip is
  gone, only untrusted attempts record one (planned; quang, 2026-12-10, ants-lxj; ants-v7k).

## Waits

`task_wait` parks a task on another task, a pull request, a CI run, background commands, a job (planned; quang,
2026-12-16, ants-fk5.2), a reply, missing input, a time or reviews, until a deadline, which only `time` lacks a default
for (docs/tasks.md#waits). The daemon watches waits with no model, apart from the sense provider (quang, 2026-12-01,
ants-h38qy, C9). A wait that ends wakes the ant on the attempt's thread with what happened, as data and not as
instructions, except a person's reply, which is itself the next prompt (docs/tasks.md#waits). A new `task_wait` replaces
the armed one.

- **A pull request as the result.** When a task waits on its pull request as its result, the merge closes the task as
  done with no turn; a task whose work continues after the merge says so in its acceptance (quang, 2026-12-01,
  ants-h38qy, C4).
- **No close as done before the result lands.** A task whose result is a pull request that has not landed is not
  closed by `task_done` done: the call becomes a wait on that pull request as the result, the reply says so, and the
  task closes as done when it lands (quang, 2026-12-10, ants-tcs; built in ants #74). Landed means merged, with its
  commits, the head or the merge commit, recorded on its link (ants-vd4.3); a pull request closed because another
  carried its commits lands with the carrying one, once that one is linked to the task too (quang, 2026-12-10,
  ants-tcs; ants #74).
  - A pull request that is the result of several tasks closes each of them as it lands (quang, 2026-12-10, ants-tcs;
    ants #74).
  - A result pull request closed without landing wakes the ant of each task waiting on it, whether it is the task's
    only pull request or one of several, to link a new one or close the task as failed (quang, 2026-12-10, ants-tcs;
    ants #74).
  - A board lead's `task_done` done or a human's close may still close the task as done with a reason, recorded as an
    override that names the pull request not landed (quang, 2026-12-10, ants-tcs; ants #74).
  - **Keep an owner through an override** (planned, quang, 2026-12-21, ants-8ip). Before an override closes a task
    with a required open result, record the handoff of that pull request to a live task with an owner responsible
    for landing or explicitly abandoning it. Otherwise keep the original task open.
    A successor may close only after each inherited result lands, its explicit abandonment is recorded, or
    responsibility passes by the same recorded handoff to another live task with an owner. This applies to every
    closure, including failure, even when the successor has no result pull request of its own.
    Record explicit abandonment separately from landing. An intentional hold keeps its owner and says when to
    resume. Expiry calls for attention and grants no permission to merge or skip review or checks.
  - Outside that inherited responsibility (planned, quang, 2026-12-21, ants-8ip), closes as failed and tasks with
    no result pull request, such as decisions and reviews, remain unaffected (quang, 2026-12-10, ants-tcs; ants #74).
- **No forge in the board's waits.** Pull request and CI waits on GitHub and Forgejo are checked by the colony's saved
  trails `pr-blocked` and `ci-run`, so supporting another host means changing a trail, not ants (docs/tasks.md#waits).
  Waits on anthub's pull requests, check runs and reviews fire on anthub's events instead, with no trail and no polling
  (planned; quang, 2026-12-09, hub-p95.5). What they wait on is read from the state the forge supplies to ants, never
  from anthub itself, so a keeper that missed events, or a forge down for a while, loses no wait (planned; quang,
  2026-12-10, ants-y7z, hub-p95.5.1, quang, 2026-12-20, ants-jbg.1, see [ants and anthub](product.md#ants-and-anthub)).
- **Long work is a job, not a background command.** A `command` wait ends with the harness that runs the command and
  suits short local work (ants-039). Work that may outlast a turn, a harness or a day runs as a [job](jobs.md), and a
  `job` wait fires when the job ends, with no polling and after a restart of the ant's daemon, with the job's end state,
  exit status, duration, usage and log tail as data, in at most 2,000 characters (planned; quang, 2026-12-16,
  ants-fk5.2; ants-7fe). A job cancelled, superseded, lost or past its own deadline ends the wait as unable to fire,
  naming why; the wait's deadline ends the wait, not the job (planned; quang, 2026-12-16, ants-fk5.2).
- **Supplied input.** An `input` wait is met only when the named person, a lead of the board, or, as below, the board's
  owner or an admin explicitly supplies the input; an ordinary message does not meet it (ants-r0ilb.47; quang,
  2026-12-10, ants-gt0, ants-niz; an admin planned).
- **A key, never content, answers a person.** A `person` wait ends as answered only on a message carrying an exact key
  to it; nothing reads a message's content to decide (quang, 2026-12-10, ants-gt0). Three keys answer it, and the
  message is the ant's next prompt (quang, 2026-12-10, ants-gt0; docs/tasks.md#what-ends-a-person-wait):
  - any message by the waited person on the attempt's thread, a channel post or a direct message, however addressed:
    the thread names the attempt, which has one wait at most;
  - an `ants answer` to a question the ant asked on the attempt's thread, by the person waited on, as the question
    names its thread;
  - `ants reply TASK TEXT`, by which the waited human replies to the ant on the thread of the task's live attempt; it
    fails, sending nothing, when no attempt at the task waits on that human, or on anyone that human may answer for
    (ants-niz).

  A message carrying none of these keys, on a new thread, another thread, or a direct message naming no task, ends no
  wait: the ant gets it as any other message and may end its own wait (quang, 2026-12-10, ants-gt0).
- **The board's owner or an admin answers for anyone.** The human who owns the board, and an admin from a device
  carrying the admin role, may answer a `person` or `input` wait at any task of the board, whoever it names, so a task
  parked on a busy lead or worker does not wait on them for what the owner already knows: a person wait by the keys
  above, as if the person waited on had sent them, and an input wait by supplying the input (quang, 2026-12-10,
  ants-gt0, ants-niz; an admin planned, needing a signed admin proof on the wire). The task's log records who answered for whom ("answered for ganondorf by quang"),
  and the wake tells the ant who answered. The person named still answers their own wait, a lead its own included
  (quang, 2026-12-10, ants-gt0).
- **Approvals are reviews, not persons.** An ant waiting on an approval of its anthub pull request waits on the review,
  never on a person (quang, 2026-12-10, ants-gt0; hub-p95.5), and an ant's `whoami` and the task docs say so.

**Repeated timers** (planned, quang, 2026-12-20, ants-ynm). A timer wakes the author and requests no review.
On the first qualifying pair in a [missing review episode](#reviews-and-rulings), recheck after
automatic dispatch. If still missing, prompt the author once for that episode, naming the pull request and head,
how to wait on review or who can fix the dispatch obstacle. Keep the timer and the author's other work intact.

A timer records no purpose. Count a pair only if the first timer actually fired and the same attempt sets the
next one without an intervening wait or replacement. At each setting, the same pull request must be the only
open result, with approval the sole forge blocker and review still missing. Keep the evidence from each setting
and the firing across restart. Never infer the earlier state from the later one. Exclude separately identified
schedules and uncertain evidence. An unrelated pair indistinguishable from review polling can still prompt once
(quang, 2026-12-20, ants-d4i.1).

## Reviews and rulings

**Reviews.** A board's review policy names who reviews each aspect: an ant, a human, or a team, whose member with the
fewest open reviews is chosen, or one [still blocking the merge](#reviews-and-rulings) (quang, 2026-12-25,
ants-93y.1). When the author waits on review, one review task is created per rule of the policy; authors do not name
reviewers each time (quang, 2026-12-01, ants-h38qy, C5). The reviewer posts the verdict on the pull request and closes
the review as done with `approve` or `changes`; failed means the review could not be made: "if changes are needed, why
would task_done failed" (quang, 2026-12-03, ants-mwkci). The author's wait fires once every review of the round closes,
or at the first asking for changes or failing (docs/tasks.md#reviews-and-rulings).

The board itself decides no merge policy (ants-r0ilb.31). A review recorded on anthub will close the reviewer's review
task with the same verdict, at the commit approved (planned; quang, 2026-12-09, hub-p95.5).

**Missing first review** (planned, quang, 2026-12-20, ants-d4i). Check an open task's result pull request
while open, whatever the author's wait, even without one, with automatic merge armed or disarmed. Use the latest
result link, as for completion. An older link or a reference alone never qualifies. The forge must report that
approval blocks the current head. Dispatch immediately even while CI runs (quang, 2026-12-20, ants-d4i.1).

- A named forge reviewer alone leaves the review missing. An open Ants review task in the round covers its
  aspect. A proven older head covers none. An earlier approval lost on a push calls for re-review. An effective
  request for changes sends the work back to the author (quang, 2026-12-20, ants-d4i, ants-lls), who asks for the
  [re-review](#reviews-and-rulings) once it is answered (quang, 2026-12-25, ants-93y.1).
- Require fresh evidence from a forge covering that result, establishing the exact head, draft status, blockers
  and effective verdicts. A missing or ambiguous commit on a potentially matching review proves neither coverage
  nor absence. Missing, stale or ambiguous evidence means unknown for the affected decision (ants-d4i.1).
- Drafts and explicit holds that prevent review, including a board pause or an applicable milestone freeze,
  suppress dispatch, prompts and alerts. Require a recorded state for a hold. Never infer one from prose,
  reviewer ineligibility, disarmed merge or the author's wait (ants-d4i.1).
- A gap exists when the first approval is due and a required aspect has no current review, or no policy
  supplies a review. An episode starts at the first verified gap for the task, pull request and head. It ends
  on observed coverage of all missing aspects, the first effective approval of that head, an effective request
  for changes, draft or hold, removal of the approval blocker, replacement or loss of the result, closure of
  the task or pull request, or a push. Reassess after a push or release from draft or hold. The first approval
  ends these prompts and alerts even if another aspect failed. Remaining review obligations stand (ants-d4i.1).
- While evidence is unknown, suspend action and the clock. Across uncertainty and restart, retain the episode,
  verified duration, obstacles by aspect even without a review task, and which prompts and alerts went out.
  Resume the same episode unless an ending was observed. Never count unverified downtime (ants-d4i.1).

**Dispatch** (planned, quang, 2026-12-20, ants-lls). Request missing aspects immediately through the board's
review policy. Automatic dispatch and an explicit review wait share one round per task, pull request and exact
head, with one review per required aspect even on concurrent requests, repeated events and restart. Different
links to the same pull request identify the same result. Separate tasks retain separate rounds under their own
policies (ants-d4i.1). Preserve unrelated author waits, reviewer eligibility, independence, capacity and milestone
rules. Recheck the head and verdicts before acting. Never approve, arm, merge or waive checks through dispatch.

A missing policy, no eligible reviewer, insufficient evidence of independence or a failed review leaves a reason
for the author and lead. If eligibility depends on who pushed, an unknown pusher prevents assignment. A failed
review gives no verdict. Keep the gap visible even while another aspect is under review. Reconsider an unassigned
aspect only when its obstacle changes. A failed review needs an authorized reopening of that review task.
Replanning or repeating a wait cannot retry it (ants-d4i.1).

**Re-review by a blocking reviewer** (quang, 2026-12-21, ants-93y). A request for changes can outlive the push
that answers it, and no other reviewer's approval lifts it. When an author waits on review at a new head, the round
therefore asks each reviewer whose request for changes would still block the merge, beside the policy's aspects.

- The forge says whose requests still block at that head. One dismissed, or superseded by a later verdict of the same
  reviewer, asks nobody (quang, 2026-12-21, ants-93y). A review task closed with `changes` does not prove that the
  request still blocks. When a request is dismissed while its re-review is open, that review closes as no longer needed,
  unless it also covers a policy aspect (quang, 2026-12-25, ants-93y.1). One left open from an older head closes the
  same way once its reviewer has answered at the new head, the pull request is closed or replaced as the task's result,
  or the author's next round does not ask that reviewer. Unknown evidence closes nothing (quang, 2026-12-29,
  ants-93y.1).
- Ask each blocking reviewer once per task, pull request and head. One the policy already picks gets a single review,
  serving both. Repeated requests and restart add none (quang, 2026-12-21, ants-93y). The review of one the policy did
  not pick covers no aspect (quang, 2026-12-25, ants-93y.1).
- A team rule picks a blocking member of the team over the one with the fewest open reviews, if that member may review
  the head, so that one review serves both. Of several, one takes the aspect and the others get reviews of their own,
  covering no aspect (quang, 2026-12-25, ants-93y.1).
- Each later head asks again those who still block it, and no longer those who do not (quang, 2026-12-21, ants-93y).
- A request made at the current head is the author's to answer, and this rule adds no review for it. A push alone asks
  no blocking reviewer either, as only the author knows the request is answered: automatic dispatch of a missing first
  review stays suppressed while a request for changes is effective. When a wait on the pull request is refused or fires
  on a request made at an earlier head, it therefore tells the author to wait on review at the current head (quang,
  2026-12-25, ants-93y.1).
- Report a blocking reviewer who cannot be asked to the lead, without retrying in a loop (quang, 2026-12-21, ants-93y):
  one retired, disabled for tasks, outside the colony or ineligible to review, as the task's worker, the pull request's
  author or the head's last pusher is. Tell the author too. Report once per head, naming the reviewer, pull request,
  reason and next safe action, and reconsider only when the reason changes. The other reviews go ahead, and nobody is
  asked instead, as another approval would not lift the request. A reviewer only held for now is asked, under the usual
  clocks (quang, 2026-12-25, ants-93y.1).
- A policy aspect with no eligible reviewer does not keep blocking reviewers from being asked. The author and lead hear
  of the aspect as they do for a missing first review (quang, 2026-12-25, ants-93y.1; planned for the lead where only
  the pull request's author or last pusher could review it, ants-whh).
- Where the forge supplies evidence of who blocks, missing, stale or ambiguous evidence means unknown, never nobody. Ask
  for the policy's aspects, tell the author the blocking reviewers are unknown, and add them to the same round if fresh
  evidence for that head names them while the author's wait is open. After it fired, the author's next wait on review
  asks them. A pull request of a forge that supplies no such evidence gets the policy's reviews alone, with no notice
  (quang, 2026-12-25, ants-93y.1; "no notice" planned, ants-2qu). Until a forge that supplies it has published the pull
  request at that head with its author and last pusher, the wait on review is refused and the author told at once, as
  for any review (quang, 2026-12-29, ants-93y.1; docs/tasks.md#reviews-and-rulings).
- The author's wait counts these reviews like the round's others. Its wake names each reviewer whose request still
  blocks at that head, asked or not, and any unknown. A round of approvals never reads as ready to merge while a request
  stands on the forge, as after an approval given on the board alone (quang, 2026-12-25, ants-93y.1).

Such a review follows its task's priority and milestone and the reviewer's capacity, as any review does. Asking never
approves, dismisses a request, arms, merges or waives a check (quang, 2026-12-25, ants-93y.1).

**Rulings.** A task of kind `decision` asks for a ruling that only its assignee or a human makes, recorded as its close
reason. A question needing no record is a message (docs/tasks.md#reviews-and-rulings).

## Stalls and the lead's digest

A task not started, not pulled, or parked past its wait's deadline stalls after its clock; a running attempt has no
clock, as the turn-end rule covers it, and neither has a human's task, nor a task a milestone's focus holds
([Milestones](#starting-work-with-a-focus); planned, ants-nu3) (ants-r0ilb.20;
docs/tasks.md#clocks-stalls-and-the-leads-digest). A stall reaches the board's lead, then climbs the leads above, and
past the top lead reaches the board's owner. A lead hears of stalls in one digest, replaced while unread, naming stalled
tasks, tasks whose assignee is held, and pool tasks no idle member pulled (ants-r0ilb.21). A recoverable task moved
back to the pool is no stall: its pool clock starts with the move, and only a stall there reaches the lead
([Assignment and pools](#assignment-and-pools); quang, 2026-12-15, ants-r5l).

**Prolonged missing review** (planned, quang, 2026-12-20, ants-m5m). After more than ten minutes of verified
missing review, including unresolved dispatch failures, show one blocker in both the board and the lead's digest
(quang, 2026-12-20, ants-d4i.1). Name the task, owner, pull request, head, elapsed time, cause and safe next
action. Update the same entry as causes change, alert once across restarts and clear on resolution. Show
uncertainty as unknown and deliberate holds as held, outside the blocker count. A pull request still needing
approval cannot also be reported as eligible to merge and idle.

The digest also names work blocked without stalling, across boards (planned; quang, 2026-12-14, ants-w62): waits that
close a cycle across tasks, pull requests and reviews; workers that report health but take no work; wakes that never
started their turn; and, where a forge reports them, eligible pull requests idle over ten minutes and CI failing again
outside a change. Each names the task, pull request, owner, cause, elapsed time, evidence and next safe action. A
blocker reaches the board's lead first and climbs as a stall does; it never stalls a running attempt, and recovery stays
within existing authority. Checks follow events with a bounded periodic pass, alert once per blocker even across
restarts, and report data stale or missing as unknown, never as a blocker. A colony without a forge loses only the
forge's cases (quang, 2026-12-10, ants-lxj).

**Blocked stacks** (planned, quang, 2026-12-21, ants-8ip). Board blockers and the lead's digest also find required
open results left without an owner by earlier overrides. Follow stacked pull requests to the blocking parent and
show the root cause, including conflicts, any missing owner and the affected tasks. A required parent can block
the stack even when ineligible to merge. Respect active holds and flag expired ones. Report unavailable forge
evidence as unknown. Clear each finding once resolved, including when the result lands or is explicitly abandoned.
Reporting never merges a pull request.

## Tasks for a person

A task assigned to a human enters no ant's queue: the human gets a notice, sees it on Home and in `ants status`, and
closes it (docs/tasks.md#tasks-for-a-person).

Routine progress of an automated attempt, such as pull requests, reviews, checks and retryable failures, stays on the
task's thread and reaches no human's inbox; questions, direct requests and escalations still reach their recipients
(ants-r0ilb.49).

## Untrusted origins and triage

A task is of untrusted origin when a webhook created it, or an ant did on a thread a webhook or schedule started, or on
the thread of an attempt at another untrusted task. It waits in the lead's triage until the lead or a human accepts or
assigns it, and prompts mark its text as data from outside trust (docs/tasks.md#guards).

The attempt thread of an untrusted task stays untrusted for the task and team tools, even after the attempt ends: tasks
created there are untrusted, other task and team writes are refused, and the attempt still declares where its own task
stands (quang, 2026-12-03, ants-wsflj.7; ants-r0ilb.42). There, only saved trails run, as untrusted runs; when none
serves, the attempt records why, marked untrusted, so a human can save a trail for that kind of work (quang, 2026-12-03,
ants-ck040, C4); it is the one attempt that may give a reason in place of a run (quang, 2026-12-10, ants-lxj). It
runs no [job](jobs.md#trust) until forage's VM isolation is verified (planned; quang, 2026-12-16, ants-7fe).

## Guards

- **Spend and slots.** Thread caps bound an attempt's spend (ants-r0ilb.24); slot limits and an hourly wake cap bound
  each ant (docs/tasks.md#guards).
- **No outside dependency.** The board, its waits and its starting of work need ants alone; ants never depends on anthub
  and works fully without it (quang, 2026-12-10, ants-lxj).

## Surfaces

- **CLI.** `ants task`, `ants board` and `ants colony set --trails`, with a human's credentials
  (docs/tasks.md#where-it-shows); `ants reply TASK TEXT` answers a person wait on the CLI's human (quang, 2026-12-10,
  ants-gt0; docs/cli.md). For the board's owner or an admin, `ants reply` and `ants task supply-input` answer a wait on
  anyone of the board (quang, 2026-12-10, ants-gt0, ants-niz; an admin planned). `ants task close` as done of a task whose
  result pull request has not landed is an override, its reason marked so (quang, 2026-12-10, ants-tcs; ants #74).
  Board and task views name blocked work ([above](#stalls-and-the-leads-digest); planned, ants-w62).
- **`ants chat`.** Boards under Work, `/task`, `/board`, `/colony`, and Home (docs/tasks.md#where-it-shows). Under
  Work, the board's owner and an admin get **Reply on task** and **Supply input** on any person or input wait of the
  board, as on their own (planned; quang, 2026-12-10, ants-gt0, ants-niz), and a message they post on the attempt's
  thread answers its person wait (ants-niz; an admin planned). Work names a board's blocked work, and Home a blocker escalated to the human
  (planned, ants-w62).
- **Web client.** No board yet; a board view with the trail gate, references and supplied input comes with parity with
  `ants chat` (planned, ants-rix).
- **MCP tools of an ant.** `task`, `task_wait` (with a `job` kind, [jobs.md](jobs.md#surfaces), planned, quang,
  2026-12-16, ants-fk5.2), `task_done` and `task_release` (docs/tasks.md#where-it-shows); a lead's digest names
  workers that report health but take no work and wakes whose turns never started (quang, 2026-12-14, ants-w62;
  ants-ik7.4, ants #292; ants-ik7.5, ants #376). `task` show and why list the blockers
  that name the task, with no new tool (quang, 2026-12-14, ants-w62; ants-ocx, ants #276);
  `task_done` done on a task whose result pull request has not landed turns into a wait on it ([above](#waits);
  quang, 2026-12-10, ants-tcs; ants #74). An answer for another gives ants no new tool: the board's owner and
  an admin are humans, and an ant's `supply_input` stays the named ant's and a lead's; the wake names who answered.
- **Admin orders.** None: task rights cover the board (ants-r0ilb.48), and an admin answers a wait with the admin
  device's own credentials, not by an order to a machine.
- **`ants doctor`.** Warns of boards without a lead or channel, unserved ants' tasks, stalls, harnesses unable to
  enforce the trail gate, and the trail rule off or often skipped (docs/tasks.md#where-it-shows), and of blocked work
  ([above](#stalls-and-the-leads-digest); planned, ants-w62). Nothing new for an
  answer for another: it is a person's choice, recorded in the task's log, not a fault of the colony.
- **Docs and skills.** docs/tasks.md and `contrib/skills/ants-tasks`, which say who may answer each wait: the skill
  tells an ant that the board's owner or an admin may answer for the person it waits on, named in the wake (ants-niz;
  an admin planned), and that `task_done` done waits on a result pull request not landed yet (quang, 2026-12-10, ants-tcs;
  ants #74). `ants chat`, admin orders and `ants doctor` need nothing new for it: the close goes through the keeper's
  rules wherever it is asked, and a waiting task is no fault of the colony.

The handoff rule applies wherever a task closes. Board blockers and the lead's digest show blocked stacks.
docs/tasks.md and `contrib/skills/ants-tasks` explain handoffs, holds and abandonment (planned, quang, 2026-12-21,
ants-8ip).

Missing reviews use the blocked-work views above and the existing review policy. The author receives the prompt
on the attempt's thread. No new admin order or tool is needed. docs/tasks.md and `contrib/skills/ants-tasks`
explain when to wait on review and how to resolve a failed request (planned, ants-d4i.1).

A re-review by a blocking reviewer is a review task like any other wherever tasks show, so the CLI, `ants chat`, the
web client, MCP tools, admin orders and `ants doctor` need nothing new. One who cannot be asked shows in the
blocked-work views and the lead's digest. docs/tasks.md and `contrib/skills/ants-tasks` tell authors to wait on review
at the new head, never to create the review task (quang, 2026-12-25,
ants-93y.1).

A recoverable assignment reaches the surfaces that assign and show tasks ([above](#assignment-and-pools); quang,
2026-12-15, ants-r5l):

- **CLI and MCP tools of an ant.** `ants task` and the `task` tool mark an assignment recoverable when creating or
  assigning a task, and clear the mark, under the rights to assign; `show` and history name the mark and any move.
- **`ants chat`.** `/task show` and `/task history` name the mark and the move; Work shows the mark with the
  task's assignee (planned, ants-we8).
- **Web client.** None until it has a board (ants-rix).
- **Admin orders and `ants doctor`.** None: the mark is a choice recorded on the task, and acts on no machine; a move
  that finds no taker is a stall, which `ants doctor` already reports.
- **Docs and skills.** docs/tasks.md says when a recoverable task moves and what never does;
  `contrib/skills/ants-tasks` tells an ant that a recoverable task it holds may go back to the pool, and that its own
  start keeps it.

Milestones reach every surface, all reading the one log, so after a restart each agrees with the others on a
milestone's scope, owners, progress, remaining blockers and why each held task is held (planned; quang, 2026-12-14,
ants-nu3):

- **CLI.** Commands to create a milestone with its name and, per board, its `--release-version` (`--version` stays
  the CLI's own), scope it and mark its blockers, invite and accept, decline and leave, activate and switch focus,
  freeze and grant exceptions, record and sign off candidates, remove work after showing what the removal affects,
  carry over and complete, to set a board's spillover and backlog, and to list and show milestones; `ants task`
  assigns a task to a milestone and `ants task why` names a hold by the focus (quang, 2026-12-14, ants-nu3).
- **MCP tools of an ant.** The same acts under the same rights, through the task tools, and `why` explaining a hold,
  so an ant knows why it was given one task over another (quang, 2026-12-14, ants-nu3).
- **`ants chat`.** A milestone view under Work: progress, blocked work, pending reviews, dependencies and readiness, by
  board and overall, the work originally committed, added, completed, removed and carried over apart, each hold's
  reason and each removal's evidence, and the acts of the CLI under `/milestone` (quang, 2026-12-14, ants-nu3;
  [clients.md](clients.md#ants-chat)).
- **Web client.** The same status view, read-only, as the web device reads tasks read-only (quang, 2026-12-14,
  ants-nu3; [clients.md](clients.md#the-web-client)).
- **Admin orders.** None: a milestone is the boards' and their tasks', under their rights, and acts on no machine.
- **`ants doctor`.** Nothing new: a pending board, a frozen task or an idle ant under a strict focus is a planning
  choice, which `why` and the views explain, not a fault of the machine.
- **Docs and skills.** docs/tasks.md says the rules, the order and the rollout, with an example across boards;
  `contrib/skills/ants-tasks` tells an ant how a focus orders its work and how to read a hold (quang, 2026-12-14,
  ants-nu3).

## Out of scope, and why

- **Importing a tracker.** A board's first tasks are entered by hand: "Let not make import bd a feature, we should
  import manually afterward. Bd-sync isn't widely used" (quang, 2026-12-01, ants-rb3tm.15).
- **Requirements on the board or in bd.** Requirements live in this spec, `docs/spec`; the board and bd keep none
  (quang, 2026-12-10, ants-lxj).
- **Replacing messages or sense.** Questions and discussion stay messages; memories, reminders and promises stay in
  sense (quang, 2026-12-01, ants-h38qy, C7; ants-r0ilb.29; quang, 2026-12-10, ants-lxj).
- **Lead-only assignment.** It was the bottleneck; pulling by area replaces it (quang, 2026-12-01, ants-h38qy, C2).
- **Unlimited parallel tasks, or nothing new until pull requests merge** (quang, 2026-12-01, ants-h38qy, C6).
- **A per-board trail switch** (quang, 2026-12-03, ants-ck040, C7).
- **Trails for every turn.** Only task attempts need them (quang, 2026-12-03, ants-ck040, C1).
- **Blocking untrusted tasks until a human saves a trail.** A marked skip instead (quang, 2026-12-03, ants-ck040, C4).
- **Releasing from a milestone.** No milestone act tags, publishes or deploys; each project releases on its own
  (quang, 2026-12-14, ants-nu3).
- **Moving tasks between boards for a milestone.** Tasks remain on their home boards (quang, 2026-12-14, ants-nu3).
