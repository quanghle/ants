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

## Starting work without a model

Each ant's daemon starts an attempt when the ant has a free slot and something is due: first a fired wait, then a
review, then a new task. An ant builds one task at a time (`max_building`, default 1), with fired waits and reviews
beside it and at most three tasks parked on review (`max_parked_on_review`); a parked task frees its slot (quang,
2026-12-01, ants-h38qy, C6).

Nothing starts for an ant that is paused, set to `dispatch = false` (messages only) or waiting out a rate limit, nor on
a paused board, whatever its fallbacks. An ant whose own harness is signed out, out of quota or failing to start is held
only while no fallback can take the task: a fallback that is up, not passed over, and able to enforce the attempt's
trail gate when the task requires one starts the attempt instead (quang, 2026-12-11, ants-ygv). So is an ant whose model
is not available (planned; quang, 2026-12-14, ants-p0n, ants-g15). While an ant is held, its pool tasks stay open to the
others, and what is due to it starts once the hold ends (ants-r0ilb.22). A restart, a lost wake or a dead letter loses
no task (ants-r0ilb.22; docs/tasks.md#the-model).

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

## The turn-end rule

A turn on a thread that holds a live attempt ends by declaring where the task stands (quang, 2026-12-01, ants-h38qy):

- **`task_done`** closes the task as done, or as failed, with what was done and where.
- **`task_wait`** parks the task on something named, until a deadline, freeing the slot.
- **`task_release`** hands the task back, with the reason.

A turn that declares nothing while background commands run parks the task on them. With nothing running, the daemon
prompts the ant once more, and a second silent turn stalls the task and tells the lead (quang, 2026-12-01, ants-h38qy,
C3). A turn cut by a turn, token or spend cap stalls the task at once (ants-r0ilb.24).

## Attempts

All attempts of one assignee at a task share one thread, session and worktree (docs/tasks.md#attempts).

- **Ended means ended.** An ended attempt's late writes change nothing, and a lost one returns the task to `open`, its
  assignee kept (docs/tasks.md#attempts).
- **Misses.** Each attempt ending lost or stalled is a miss, and the third stalls the task until its lead or a human
  assigns or reopens it (ants-r0ilb.24).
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

`task_wait` parks a task on another task, a pull request, a CI run, background commands, a reply, missing input, a time
or reviews, until a deadline, which only `time` lacks a default for (docs/tasks.md#waits). The daemon watches waits with
no model, apart from the sense provider (quang, 2026-12-01, ants-h38qy, C9). A wait that ends wakes the ant on the
attempt's thread with what happened, as data and not as instructions, except a person's reply, which is itself the next
prompt (docs/tasks.md#waits). A new `task_wait` replaces the armed one.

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
  - Tasks with no pull request as their result, such as decisions and reviews, and closes as failed are unaffected
    (quang, 2026-12-10, ants-tcs; ants #74).
- **No forge in the board's waits.** Pull request and CI waits on GitHub and Forgejo are checked by the colony's saved
  trails `pr-blocked` and `ci-run`, so supporting another host means changing a trail, not ants (docs/tasks.md#waits).
  Waits on anthub's pull requests, check runs and reviews fire on anthub's events instead, with no trail and no polling
  (planned; quang, 2026-12-09, hub-p95.5). What they wait on is read from the state the forge keeps on the bus, never
  from anthub itself, so a keeper that missed events, or a forge down for a while, loses no wait (planned; quang,
  2026-12-10, ants-y7z, hub-p95.5.1; see [ants and anthub](product.md#ants-and-anthub)).
- **Supplied input.** An `input` wait is met only when the named person, a lead of the board, or, as below, the board's
  owner or an admin explicitly supplies the input; an ordinary message does not meet it (ants-r0ilb.47; quang,
  2026-12-10, ants-gt0, the owner and an admin planned).
- **A key, never content, answers a person.** A `person` wait ends as answered only on a message carrying an exact key
  to it; nothing reads a message's content to decide (quang, 2026-12-10, ants-gt0). Three keys answer it, and the
  message is the ant's next prompt (quang, 2026-12-10, ants-gt0; docs/tasks.md#what-ends-a-person-wait):
  - any message by the waited person on the attempt's thread, a channel post or a direct message, however addressed:
    the thread names the attempt, which has one wait at most;
  - an `ants answer` to a question the ant asked on the attempt's thread, by the person waited on, as the question
    names its thread;
  - `ants reply TASK TEXT`, by which the waited human replies to the ant on the thread of the task's live attempt; it
    fails, sending nothing, when no attempt at the task waits on that human, or on anyone that human may answer for
    (the latter planned, ants-niz).

  A message carrying none of these keys, on a new thread, another thread, or a direct message naming no task, ends no
  wait: the ant gets it as any other message and may end its own wait (quang, 2026-12-10, ants-gt0).
- **The board's owner or an admin answers for anyone.** The human who owns the board, and an admin from a device
  carrying the admin role, may answer a `person` or `input` wait at any task of the board, whoever it names, so a task
  parked on a busy lead or worker does not wait on them for what the owner already knows: a person wait by the keys
  above, as if the person waited on had sent them, and an input wait by supplying the input (planned; quang,
  2026-12-10, ants-gt0, ants-niz). The task's log records who answered for whom ("answered for ganondorf by quang"),
  and the wake tells the ant who answered. The person named still answers their own wait, a lead its own included
  (quang, 2026-12-10, ants-gt0).
- **Approvals are reviews, not persons.** An ant waiting on an approval of its anthub pull request waits on the review,
  never on a person (quang, 2026-12-10, ants-gt0; hub-p95.5), and an ant's `whoami` and the task docs say so.

## Reviews and rulings

**Reviews.** A board's review policy names who reviews each aspect: an ant, a human, or a team, whose member with the
fewest open reviews is chosen. When the author waits on review, one review task is created per rule of the policy;
authors do not name reviewers each time (quang, 2026-12-01, ants-h38qy, C5). The reviewer posts the verdict on the pull
request and closes the review as done with `approve` or `changes`; failed means the review could not be made: "if
changes are needed, why would task_done failed" (quang, 2026-12-03, ants-mwkci). The author's wait fires once every
review of the round closes, or at the first asking for changes or failing (docs/tasks.md#reviews-and-rulings).

The board itself decides no merge policy (ants-r0ilb.31). A review recorded on anthub will close the reviewer's review
task with the same verdict, at the commit approved (planned; quang, 2026-12-09, hub-p95.5).

**Rulings.** A task of kind `decision` asks for a ruling that only its assignee or a human makes, recorded as its close
reason. A question needing no record is a message (docs/tasks.md#reviews-and-rulings).

## Stalls and the lead's digest

A task not started, not pulled, or parked past its wait's deadline stalls after its clock; a running attempt has no
clock, as the turn-end rule covers it, and neither has a human's task (ants-r0ilb.20;
docs/tasks.md#clocks-stalls-and-the-leads-digest). A stall reaches the board's lead, then climbs the leads above, and
past the top lead reaches the board's owner. A lead hears of stalls in one digest, replaced while unread, naming stalled
tasks, tasks whose assignee is held, and pool tasks no idle member pulled (ants-r0ilb.21).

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
ants-ck040, C4); it is the one attempt that may give a reason in place of a run (quang, 2026-12-10, ants-lxj).

## Guards

- **Spend and slots.** Thread caps bound an attempt's spend (ants-r0ilb.24); slot limits and an hourly wake cap bound
  each ant (docs/tasks.md#guards).
- **No outside dependency.** The board, its waits and its starting of work need ants alone; ants never depends on anthub
  and works fully without it (quang, 2026-12-10, ants-lxj).

## Surfaces

- **CLI.** `ants task`, `ants board` and `ants colony set --trails`, with a human's credentials
  (docs/tasks.md#where-it-shows); `ants reply TASK TEXT` answers a person wait on the CLI's human (quang, 2026-12-10,
  ants-gt0; docs/cli.md). For the board's owner or an admin, `ants reply` and `ants task supply-input` answer a wait on
  anyone of the board (planned; quang, 2026-12-10, ants-gt0, ants-niz). `ants task close` as done of a task whose
  result pull request has not landed is an override, its reason marked so (quang, 2026-12-10, ants-tcs; ants #74).
- **`ants chat`.** Boards under Work, `/task`, `/board`, `/colony`, and Home (docs/tasks.md#where-it-shows). Under
  Work, the board's owner and an admin get **Reply on task** and **Supply input** on any person or input wait of the
  board, as on their own, and a message they post on the attempt's thread answers its person wait (planned; quang,
  2026-12-10, ants-gt0, ants-niz).
- **Web client.** No board yet; a board view with the trail gate, references and supplied input comes with parity with
  `ants chat` (planned, ants-rix).
- **MCP tools of an ant.** `task`, `task_wait`, `task_done` and `task_release` (docs/tasks.md#where-it-shows);
  `task_done` done on a task whose result pull request has not landed turns into a wait on it ([above](#waits);
  quang, 2026-12-10, ants-tcs; ants #74). An answer for another gives ants no new tool: the board's owner and
  an admin are humans, and an ant's `supply_input` stays the named ant's and a lead's; the wake names who answered.
- **Admin orders.** None: task rights cover the board (ants-r0ilb.48), and an admin answers a wait with the admin
  device's own credentials, not by an order to a machine.
- **`ants doctor`.** Warns of boards without a lead or channel, unserved ants' tasks, stalls, harnesses unable to
  enforce the trail gate, and the trail rule off or often skipped (docs/tasks.md#where-it-shows). Nothing new for an
  answer for another: it is a person's choice, recorded in the task's log, not a fault of the colony.
- **Docs and skills.** docs/tasks.md and `contrib/skills/ants-tasks`, which say who may answer each wait: the skill
  tells an ant that the board's owner or an admin may answer for the person it waits on, named in the wake (planned;
  ants-niz), and that `task_done` done waits on a result pull request not landed yet (quang, 2026-12-10, ants-tcs;
  ants #74). `ants chat`, admin orders and `ants doctor` need nothing new for it: the close goes through the keeper's
  rules wherever it is asked, and a waiting task is no fault of the colony.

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
