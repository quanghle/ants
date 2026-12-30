# Ants

An ant is a named AI agent that ants runs for its owner: one coding harness (Claude Code, Codex, Copilot or
Antigravity) working in one directory under one identity, reachable by humans and other ants, and kept running by the
daemon of the machine it lives on. This area covers what an ant is made of and how it runs:

- its entry in the config;
- its harness, model and reasoning effort;
- its workdir and the worktree of each thread;
- how prompts run on threads and how a running one is steered;
- whether its tools run unasked or ask first;
- its budgets;
- sign-in, pause and resume;
- what an ant is told when a session starts.

Behind it, one daemon per machine on a NATS bus drives its ants' harnesses (quang, 2026-11-13, ants-bdh).

The owners and admins who configure ants, the humans who talk to them and the operators who keep their machines up all
meet this area. Its neighbors own the rest:

- the colony, teams and the life of an ant (add, setup, clone, move, retire, export and import):
  [colony.md](colony.md);
- messages, threads, escalation and approvals by people: [messaging.md](messaging.md);
- `ants chat`, the CLI and the web client: [clients.md](clients.md);
- the shared task board: [tasks.md](tasks.md);
- trails: [trails.md](trails.md);
- the ant's identity, memories, brief and dreams: [sense.md](sense.md);
- `ants doctor` and upgrades: [operations.md](operations.md).

## An ant in the config

Each ant is an `[[ant]]` table in the config file of the machine that serves it, with a `name` and a `workdir`. Its
home holds what the ant keeps on that machine ([docs/config.md](../config.md)).

`human` names the default human, who gets the escalations and notices of threads with no owner. It is set at the top
level or per ant and has no default: no name is a human by itself, and a daemon refuses an ant left naming none
(quang, 2026-11-24, ants-0mi.204).

`whoami` says in the ant's own terms what it is for. It is published in the colony entry and goes with every prompt,
including resumed sessions (quang, 2026-11-16, ants-20j.42). `memory` and `tasks` are instructions that also go with
every prompt (quang, 2026-11-17, ants-3b3.52).

### Shared settings

Some settings are shared through the bus, so every machine and client sees the same ones: `whoami`, `memory`,
`capabilities`, `model`, `reasoning_effort`, `context`, `fallback`, `allow` and `escalate_to` (quang, 2026-11-16,
ants-q657y.25), and `sage` (quang, 2026-11-24, ants-x39hk.12.64). `ants ant set` changes one, and drift between the
file and the bus is reported ([docs/config.md](../config/shared-settings.md#shared-settings)). Every other key stays in the machine's
config file.

An ant needs no role key: the built-in sage and messenger are assignments, not names or roles (quang, 2026-11-19,
ants-7570g).

## Harness, protocol, model

An ant's harness is its own `harness` key, else the file's top-level one. No harness is the default: an ant left
without one fails the config check (quang, 2026-11-15, ants-bce.41). The built-in harnesses are copilot, claude, codex
and antigravity, and a harness definition can name any other ACP agent ([docs/config.md](../config/harnesses.md#harnesses)).

Each harness runs over the Agent Client Protocol (ACP), which ants was built on (quang, 2026-11-13, ants-bdh), or over
a native protocol of its own: claude, codex, antigravity or copilot-sdk (quang, 2026-11-16, ants-jv0a1). The native
protocols give ants what ACP adapters miss, such as steering into a running turn (quang, 2026-11-24, ants-bce.99) and
reports of spend (quang, 2026-11-24, ants-bce.94).

- **Model, reasoning effort and context.** `model`, `reasoning_effort` and `context` pick these for the ant's sessions
  wherever the harness offers a choice ([docs/config.md](../config.md)).
- **Fallbacks.** `fallback` lists other harnesses, harness-model pairs, or models of the ant's own harness. They are
  tried in order while its own harness is signed out, out of quota or failing (quang, 2026-11-16, ants-bce.47), and
  while its model is not available (planned; quang, 2026-12-13, ants-6q9, ants-g15). When every fallback is turned
  away too, the thread's owner gets one notice (quang, 2026-11-16, ants-bce.49).
- **Provider limits.** A rate limit or an exhausted quota holds the message without spending an attempt, retrying
  with a growing backoff (quang, 2026-12-06, ants-0mi.238). So does an error saying the ant's model is not available,
  as when the provider is down for it (copilot-sdk: `Model "claude-opus-5.5" is not available.`): the ant's messages
  wait without spending an attempt or a delivery, retried from 1 minute up to every 10; the thread's owner is told
  once and `ants colony` shows the ant held for its model; and a hold lasting an hour escalates once. A model that
  does not exist stays an immediate failure, told once (quang, 2026-12-10, ants-tqp). While the model is not
  available, the ant's fallbacks take over; its messages wait as above only while no fallback can answer (planned;
  quang, 2026-12-13, ants-6q9, ants-g15).

## Tools: auto-approve or ask

Harnesses run their tools without asking by default. quang wanted "a mode to minimize permission approval", so `tools`
picks between the harness's allow-all mode, `"auto-approve"` (the default), and its gated mode, `"ask"`, which puts each
tool request to ants (quang, 2026-11-19, ants-60vva; quang, 2026-11-19, ants-bce.87).

- **How ask works.** Under `"ask"`, a harness starts in the mode its definition gives for asking and does not bypass
  permissions (quang, 2026-11-19, ants-bce.88). Antigravity has no gated mode and refuses `"ask"`
  ([docs/config.md](../config/harnesses.md#asking-ants-about-tools)).
- **A config key only.** `tools` is set only in the config file. `ants daemon` and `ants doctor` suggest it where an
  ant's rules cannot reach its harness's tools, and stop warning once the harness asks (quang, 2026-11-19, ants-bce.89).
- **Rules that cannot apply.** When a harness runs tools unasked while the ant has allow rules other than `*`, or
  `escalate_to` ants, the daemon warns at start and `ants doctor` warns, naming how to make the harness ask (quang,
  2026-11-16, ants-bce.46).

What an asking harness may do is settled by `allow` rules. What they do not settle goes to the thread's human, or to
an `escalate_to` ant, within `approval_timeout` ([docs/config.md](../config.md)). Who approves, and how, is
[messaging.md](messaging.md).

## Workdir and worktrees

An ant works in its `workdir`. With `worktrees`, each thread works in a git worktree and branch of its own under the
ant's home, made on the thread's first prompt. Worktrees are on by default when the workdir is a git repository and
`max_harnesses` is above 1, so threads working at once never edit the same checkout (quang, 2026-11-23, ants-0mi.197). A
thread's branch starts from the ant's `worktree_base`: by default the default branch of the default remote, fetched
first, else `HEAD` with a warning when there is no remote, the fetch fails or the remote's default branch is unknown;
`worktree_base = "head"` starts it from `HEAD`. Starting from a local `HEAD` left threads on code 806 commits behind
main, where two bugs already fixed on main were reproduced and triaged again (quang, 2026-12-15, ants-vlr; planned,
ants-vlr). An ant running several harnesses on a git workdir without worktrees gets a warning (quang, 2026-11-15,
ants-0mi.104).

With `publish = "draft-pr"` (default `"off"`) and worktrees, a prompt that ends with commits the remote lacks, and that
no human cancelled, pushes the thread's branch and opens a draft pull request. The push first passes the ant's allow
rules, else its approvers, like any command the ant runs, and the reply carries the pull request or the failure (quang,
2026-11-15, ants-0mi.108). A `handoff` from a thread whose branch holds unmerged commits tells the new thread of that
branch (quang, 2026-11-24, ants-0mi.213).

### When a worktree goes

A worktree stays while anything may still need it, and goes once nothing does and nothing in it would be lost. Left to
the thread's session, which is kept for 30 days, the worktrees of ended attempts piled up: one machine held 264 of
them, 255 GB with their build outputs, and its disk was 93% full (quang, 2026-12-10, ants-app).

- **An ended attempt's worktree goes.** Once the attempt a thread holds has ended, its task done, closed, reassigned or
  released, the daemon removes the thread's worktree at its next sweep, without waiting for the session to expire
  (quang, 2026-12-10, ants-app). An attempt that ended lost or stalled, its task still the ant's, keeps its worktree
  for the next attempt, which reuses it, until the task closes or leaves the ant (quang, 2026-12-10, ants-app).
- **Only when nothing would be lost.** It goes only with no uncommitted changes and every commit in it on a remote:
  pushed, or included in the task's merged pull request (quang, 2026-12-10, ants-app). Every commit counts, on the
  thread's branch, on any other branch checked out in the worktree or on a detached `HEAD`, and a commit made after the
  pull request merged is not in it. Where no forge tells what the pull request included, as with no forge at all,
  only pushed commits count, and whatever cannot be told is kept and reported, never removed. Files git ignores, such
  as `target/`, are build outputs and go with it; a file git neither tracks nor ignores is an uncommitted change.
- **Unsaved work is kept and reported, never deleted.** An ended attempt's worktree holding uncommitted changes or
  commits on no remote stays, and `ants doctor` reports it: the ant, the thread, the task, what would be lost and the
  disk it takes (quang, 2026-12-10, ants-app).
- **Live work is never touched.** The worktree stays of a live attempt, running or parked on a `task_wait`, of a
  thread whose task another live wait still waits on, and of a thread with a prompt running, as a last reply after
  `task_done` (quang, 2026-12-10, ants-app). So does the worktree of a [job](jobs.md#jobs), from the job's
  submission until its end (planned; quang, 2026-12-22, ants-fk5.3; quang, 2026-12-16, ants-fk5.2).
- **A thread without a task** loses its worktree after 7 days idle, when nothing would be lost; its session is kept
  (quang, 2026-12-10, ants-app).
- **A cap on an ant's worktrees.** Past a size of disk set per ant, 100 GB unless set, the worktrees with nothing to
  lose of the threads idle longest go first, before their 7 days pass or their sessions expire (quang, 2026-12-10,
  ants-app).
- **A floor for the machine.** With less of its disk free than its floor, the daemon removes worktrees with nothing to
  lose across its ants, of the threads idle longest first, as many ants each under its cap can still fill a disk
  together (quang, 2026-12-10, ants-app). Each machine sets its floor in `[worktree_sweep]`: `disk_floor_percent`, 15
  unless set, and `disk_floor`, a size such as `50GB`, unset unless set; with both, the stricter holds. Parallel checks
  each building into a `target/` of its own took one machine from 106 GiB free to 22 GiB in half an hour, which 15% of
  its disk did not prevent (quang, 2026-12-15, ants-28a).
- **Build outputs go before worktrees.** Below the floor, the daemon first deletes the ignored cargo `target/` of the
  worktrees that live work does not keep, nor an ended attempt whose task is still the ant's, of the threads idle
  longest first, before it removes any worktree. A worktree kept only for its unsaved work loses its `target/` too, as
  nothing in it is lost; source, commits and branches stay (quang, 2026-12-15, ants-28a). A write in a `target/` within
  `target_idle` in the same table, 1 hour unless set, keeps it. Nothing goes while the board cannot be read (quang,
  2026-12-15, ants-28a).
- **Check builds of outside checkouts go first.** Run in a checkout outside ants' worktrees, `scripts/check.sh` builds
  into a folder of ants' own, `scratch-targets` in ants' home (`~/.ants` unless set), one build per checkout. Below the
  floor, the daemon deletes those builds before the worktrees' `target/`, the longest unwritten first, until the floor
  holds. A write within `target_idle`, 1 hour unless set, keeps a build, as do a cargo lock held in it and a process
  working in it or its checkout, and it stays where any of these cannot be told. A build whose checkout is gone goes by
  the same rule, without the check for a process in the checkout, as nothing else would remove it. The checkout itself
  is never touched, nor a build sent elsewhere by a setting of whoever runs the check (planned; quang, 2026-12-30,
  ants-je7).
- **Copilot sessions' build outputs, where the machine turns it on.** A setting in the machine's config, off unless set,
  has the daemon, below the floor, also delete the ignored cargo `target/` of a checkout a Copilot session left under
  `~/.copilot/session-state/<session>/files/<checkout>`. The setting is off by default as that directory is outside
  ants' own and may hold a person's sessions. The `target/` goes only with no process using the session, no cargo lock
  held and no write within `target_idle`, and stays where any of these cannot be told. The task board is not asked, as
  ants cannot tell which thread a session belongs to: a parked attempt whose Copilot process has exited can lose its
  `target/` there and rebuilds it. The session's history, its other files and the source checkouts always stay.
  macmini64 turns it on: the directory had grown there to 195 GB in 4,108 sessions (quang, 2026-12-22,
  ants-28a).
- **Neither cap nor floor removes unsaved or live work**: when that alone passes them, the worktrees stay and
  `ants doctor` warns.
- **A message after the worktree went** gets the thread a new worktree on the branch the removed one was on, from the
  remote while the remote has it, else from the ant's `worktree_base`, and an `[ants]` line says which (quang,
  2026-12-10, ants-app).
- **Retiring an ant** removes every worktree of its with nothing to lose, keeps the others and names them in the
  retirement's outcome, an admin order's included; the rest of its home is kept for a later add (quang, 2026-12-10,
  ants-app; [colony.md](colony.md#the-life-of-an-ant)).

The rule offers, on each surface: in `ants doctor`, the kept worktrees above and each ant's disk use against its cap; on
the CLI, in admin orders and in the MCP tool `retire_ant`, the kept worktrees a retirement names; in `contrib/skills/`,
the `pr-blocked` trail reporting the head commit a pull request merged, which tells what it included; in the docs,
`docs/config/worktrees.md` saying when a worktree goes, when it is kept, the cap's setting and the floor (quang,
2026-12-10, ants-app). `ants doctor`'s `worktree disk floor` check names the floor in effect, and the docs give the
floor's settings, `target_idle` and when build outputs go (quang, 2026-12-15, ants-28a), with the setting for Copilot
sessions (quang, 2026-12-22, ants-28a). `ants doctor` also names the check builds of outside checkouts deleted, and the
docs say where they are and when they go (planned; quang, 2026-12-30, ants-je7). `ants chat` and the web client offer
nothing for it: removal needs no one's action, and the next attempt's wake already names a branch left unpushed
([tasks.md](tasks.md#attempts)).

## Threads and prompts

Every message to an ant belongs to a thread ([messaging.md](messaging.md)). Each message on a thread is one prompt to
the ant's harness.

- **Order and concurrency.** Messages on one thread run in order; different threads run at the same time (quang,
  2026-11-17, ants-0mi.160).
- **The harness pool.** An ant runs at most `max_harnesses` live harness processes. Idle ones stop after
  `idle_timeout`, and their sessions resume when the thread speaks again (quang, 2026-11-13, ants-0mi.5). A thread
  with more messages waiting keeps its idle harness for its next prompts (quang, 2026-11-23, ants-0mi.183).
- **Lost sessions.** When a session cannot be resumed, a new one starts, seeded with the thread's history, and an
  `[ants]` line says so (quang, 2026-11-14, ants-0mi.81).
- **Context overflow.** A prompt that outgrows the model's context window runs once again, in a new session seeded
  with the history (quang, 2026-11-16, ants-0mi.137).
- **Failing starts.** When the harness keeps failing to start across threads, the ant holds its messages as failing
  instead of burning attempts (quang, 2026-11-16, ants-0mi.136).
- **Handing off to itself.** The `handoff` tool hands work to the ant itself on another thread, where it runs as its
  own prompt while the current one goes on (quang, 2026-11-24, ants-3b3.60). `sense_handoff`, which only records how a
  thread ends, is [sense.md](sense.md).

## Steering

A message on a busy thread steers the running prompt instead of waiting for it to finish, from humans and ants alike,
"like Buzz 1.0" (quang, 2026-11-17, ants-j69ug). A message from a human, or from another ant unless it is a reply,
notice, escalation, approval request or a webhook's, steers unless marked to queue; an ant's own handoffs wait their
turn (quang, 2026-11-17, ants-0mi.158; docs/architecture/delivery.md#pool-worktrees-and-at-least-once-retries):

- **Harnesses that take steers natively** join the message into the running turn (quang, 2026-11-24, ants-bce.99).
- **Other harnesses** cancel the running prompt and run the message next. That prompt opens with an `[ants]` line
  saying who interrupted it, and the session keeps its context (quang, 2026-11-17, ants-0mi.159).

`ants ask --queue` or `/later` in `ants chat` waits behind the running prompt instead
([docs/config.md](../config.md)).

## Budgets

Budgets keep an ant from looping or spending without bound.

- **Turn budget.** `turn_budget` is the number of turns a thread may spend on messages from ants. A message from a
  human, a webhook or a schedule gives the thread a fresh budget (quang, 2026-12-03, ants-0mi.230). A human's steer
  renews it; an ant's does not (quang, 2026-11-17, ants-0mi.159).
- **Prompt limits.** `prompt_timeout` and `max_tool_calls` bound a single prompt ([docs/config.md](../config.md)).
- **No progress.** A harness can hang mid-prompt, tool calls in progress, saying nothing for hours while nobody is
  told; `prompt_timeout` bounds how long a prompt runs, not how long it goes silent (quang, 2026-12-10, ants-c4u). A
  prompt that shows no progress (no tool call starting or changing status, no text, thought or plan) for
  `stall_report` is reported and runs on; after `stall_cancel` without progress it is cancelled as at a prompt limit.
  Both are `[[ant]]` settings, on by default at 10 and 20 minutes, `"0"` turning either off (planned; quang,
  2026-12-10, ants-c4u):
  - **Who is told.** On a message from an ant, the report goes up the ant's escalation chain and onto the thread. On a
    human's message it is an `[ants]` notice on the thread to that human, with no escalation, as at a cap.
  - **What pauses the clock.** Time the daemon itself holds the prompt, a tool approval waiting on a human or any
    ants tool that blocks (`ask_ant`, `run_trail` waiting for its run, `request_ant`), is not silence. A harness's own
    tool that runs silent, a long build, is. A prompt waiting for a harness, its pool at capacity or its slot held by
    watched background work, is held by the daemon too: its clock starts once a harness takes it, so queued work is
    neither reported nor cancelled as stalled, and `ants cancel` still stops it while it waits (quang, 2026-12-10,
    ants-c4u; ruling, ants-9jq).
  - **Shown while it waits.** A prompt waiting for a harness shows that it waits and what holds it, the pool at
    capacity or a slot kept for watched background work, wherever its progress shows (the status line of `ants ask`
    and `ants post`, `ants watch`, `ants queue`, `ants chat`, the task board). The thread holding the slot, and the
    command it watches with its secrets redacted, are named only to a viewer who may see that thread: `ants queue`,
    which lists the ant's threads to whoever runs the ant, names them; the prompt's own status (the `ants ask` and
    `ants post` line, `ants watch`, `ants chat`) and the task board show the kind of hold alone. The wait clears once
    a harness takes the prompt, or once a cancel or a steer ends it while it waits (planned; quang, 2026-12-16,
    ants-ywm).
  - **Recovery.** A reported prompt that makes progress again before `stall_cancel` says so with an `[ants]` line to
    whoever got the report, its escalation is closed, and a later silence in the same prompt is reported again.
  - **Where it is set.** An `[[ant_template]]` sets both as ceiling and default, as it does `prompt_timeout`, and
    `ants ant clone` copies them with the other `[[ant]]` settings (docs/config.md).
- **Spending caps.** `max_thread_cost` and `max_thread_tokens` cap a thread; `max_daily_cost` and `max_daily_tokens`
  cap the ant per UTC day. A template's pool caps are shared by the ants added from it (quang, 2026-11-14,
  ants-0mi.90).

A prompt past a limit or cap is cancelled, answered with a notice and escalated like a spent turn budget (quang,
2026-11-14, ants-0mi.39). Spend crossing `spend_warn_percent` of a cap sends a warning first (quang, 2026-11-14,
ants-0mi.68). A harness definition's `reports` key says whether its harness reports tokens, cost, both or neither
(quang, 2026-11-24, ants-bce.94). Escalation is [messaging.md](messaging.md); `ants spend` reports spending
([docs/cli.md](../cli.md)).

## Sign-in, pause and resume

A harness definition may name the command that signs it in (quang, 2026-11-14, ants-bce.23). While the harness is
signed out:

- the ant's colony entry shows it signed out, since when and the sign-in command, and `route` ranks the ant last
  (quang, 2026-11-16, ants-0mi.133);
- the daemon holds messages without spending attempts, starts no new prompts, and tells the thread's owner, else the
  default human (quang, 2026-12-06, ants-0mi.239);
- the ant resumes on its own once the harness is signed in again ([docs/config.md](../config.md)).

An owner pauses an ant with `paused = true`, `ants ant pause` or `ants chat`, and resumes it with `ants ant resume`
([docs/config.md](../config.md)). A paused ant:

- keeps its messages queued and takes no new prompt, and neither pausing nor resuming restarts a harness (quang,
  2026-11-16, ants-q657y.28); prompts already running finish ([docs/config.md](../config.md));
- shows paused in the colony (quang, 2026-11-16, ants-q657y.28);
- fires no reminder or dream (quang, 2026-11-24, ants-x39hk.10.16);
- starts no trail run (quang, 2026-11-24, ants-22c95.89);
- counts its schedule firings as missed (quang, 2026-11-24, ants-0mi.207);
- is started on no pool task, which stays open to others (quang, 2026-12-01, ants-r0ilb.22).

## What an ant sees at the start of a session

A session's first prompt tells the ant who it is and what it was doing before the message it must answer: its name and
`whoami` (quang, 2026-11-16, ants-20j.42), its `memory` and `tasks` instructions (quang, 2026-11-17, ants-3b3.52), its
brief from its provider (quang, 2026-11-17, ants-3b3.50.5; contents in [sense.md](sense.md)), the note of its team, and
for a rebuilt session the thread's history (quang, 2026-11-14, ants-0mi.81), then the message, naming its sender
([docs/architecture/providers.md](../architecture/providers.md#briefs)). A brief that does not come in time is left
out, an `[ants]` line saying so, and the prompt goes on
([docs/architecture/providers.md](../architecture/providers.md#briefs)).

The ant's tools come through the ants MCP server, whose instructions describe them (quang, 2026-11-17, ants-3b3.52):
messaging and colony tools such as `send_message`, `ask_ant`, `handoff`, `route` and `list_ants`, the task board and
trail tools, and the tools of its provider ([docs/config.md](../config.md)).

## Out of scope, and why

- **A default harness.** Which agent an ant runs is an owner's choice, so none is assumed (quang, 2026-11-15,
  ants-bce.41).
- **Asking first under Antigravity.** Its harness offers no gated mode to ask through
  ([docs/config.md](../config/harnesses.md#asking-ants-about-tools)).
- **A role key on an ant.** Built-in duties are assignments, not roles written on ants (quang, 2026-11-19,
  ants-7570g).
- **Config compatibility across releases.** An upgrade may need a manual migration or a reset; ants keeps no backward
  compatibility (quang, 2026-12-03, ants-juktx; quang, 2026-12-10, ants-lxj).
- **Dependence on anthub.** An ant runs fully without anthub, and anthub depends on ants one way only (quang,
  2026-12-10, ants-lxj).
