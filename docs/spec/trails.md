# Trails

A trail is a Python script that coordinates several ants and humans over time. The script's code, not a model, decides
which ant takes each step, how many steps run at once and how their results merge. Each step is a message on a fresh
thread with a clean context, and a run waits for hours without holding a process and survives restarts. The owner asked
for "something like workflows, steps an ant so follow when doing a specific task" (quang, 2026-11-18, ants-tybyn). Code
keeps an ant from skipping items, an author from verifying its own work, and a goal from drifting (docs/trails.md).

Trails also form a map: every move a run makes between described places of saved trails is credited with how well the
run served its purpose, telling an ant at each place where runs went well. The owner's goal: "for ants to explore and
comeup with trails, steps itself, and eventually have an interconnected trail where it can begins and decide what step
it needs to complete the task" (quang, 2026-12-09, ants-yg6tz).

Users: humans and ants write and run trails; ants answer steps, navigate, tip and rate; humans own the map's pins, bans
and retirements; operators bound the workers. The trail rule of task attempts is in [tasks.md](tasks.md), dreams and
watchers in [sense.md](sense.md), views in [clients.md](clients.md).

## Trails, skills and sense

A skill tells one ant how to do something in one context. Sense is what an ant learns by itself, and no trail, tip or
rating enters it: "i want sense to be the identity of what the ant learn by itself. and playbook would be different
compare to skill" (quang, 2026-11-18, ants-tybyn, C1). A trail is handed to ants, colony-wide, written by humans or ants
(quang, 2026-11-19, ants-fai07).

## The script and its places

A trail is a file in the subset of Python that Monty runs on the worker (planned, quang, 2026-12-16, ants-jbg).
No process stays behind once a script stops computing (quang, 2026-11-18, ants-tybyn, C2, C3).
The script reaches the host only through a few calls
(steps to ants, questions to the owner, child runs, moves, fan-out, notes), has no files, network or subprocesses, and
the same answers always produce the same calls (docs/trails.md#the-script).

**Places.** A trail without waypoints is one place, its start. A trail may instead declare waypoints, each a described
place with what it is for, the state it takes, the outcomes it may end with, and either code (a scripted place) or
written instructions that the run's navigator works in its own turns (a freehand place). An ant choosing where a run
goes next reads places' descriptions, not their code (quang, 2026-12-09, ants-yg6tz, C1; docs/trails.md#places).

## Starting a run

Every run has a conductor (the ant whose daemon runs it), an owner (a human) and a thread it reports on (quang,
2026-11-18, ants-tybyn, C4). A run starts from:

- **a human** (`ants trail run`), shown what the run may spend before it starts (quang, 2026-11-18, ants-tybyn, C8, C9);
- **an ant** (`run_trail`), conducting the run on its thread for the thread's owner, with a saved trail, its own script
  or a goal (quang, 2026-11-18, ants-tybyn, C8; quang, 2026-12-09, ants-yg6tz, C12);
- **a schedule** (one run per firing) or **a webhook** (one run per event) (docs/trails.md#starting-a-run).

A run an ant starts from the thread of its live task attempt is that attempt's trail, however it ends (quang,
2026-12-03, ants-ck040, C6).

## Steps

Each step is a message from the conductor on a fresh thread that keeps the run's owner, and the first reply answers it
(quang, 2026-11-18, ants-tybyn, C4, C5). A step its ant cannot answer raises an error the script can catch. With
worktrees on, each step works in a checkout of its own, started from the repository's head, so it does not see earlier
steps' commits by itself: once a step leaves commits on its branch, each later step is told that branch and its ant
merges it to build on the work so far (docs/trails.md).

## Limits

A run's limits on steps, concurrency, turns, wall time and unproven moves are set at its start and may be raised on
resume, within maxima (quang, 2026-11-18, ants-tybyn, C9; docs/trails.md#limits). Each step also counts against its
ant's spending caps.

- **Runs from a step.** An ant answering a step may start runs, but they spend from the step's run and may not take a
  trail already on its route, so no step recurses with fresh limits (quang, 2026-11-19, ants-scz7k, C1). Each step
  carries a share of what its run has left, split among steps out together, and every run started while answering it
  spends from that share (quang, 2026-11-20, ants-ktac3, C1).
- **Firings.** A schedule or webhook firing may ask for any limits up to the maxima; its credentials are the operator's
  to guard (quang, 2026-11-19, ants-scz7k, C2).
- **Workers.** At most `[trails] workers` scripts compute at once per daemon, and an idle daemon runs none (quang,
  2026-11-18, ants-tybyn, C3, C11).

## Restarts, stops and resumes

A run stores each answer before acknowledging it, so a restarted daemon picks up every run where it left off (quang,
2026-11-18, ants-tybyn, C6). A run whose stored state the worker cannot read fails, its state kept; it is not migrated,
as ants keeps no backward compatibility (quang, 2026-12-10, ants-lxj; docs/trails.md#restarts-stops-and-resumes).

A stop ends a run and its child runs; a stopped run, or one that failed on a limit, resumes, with raised limits if
given. Humans start, stop and resume runs, admins also by order; an ant stops only the runs it conducts and resumes none
(docs/trails.md#restarts-stops-and-resumes).

## Routes

A run's route is the places it went through. A place ends its leg by returning, which ends the run with its result; by a
scripted move to a named place; or by a fork, which leaves the next place to the navigator (quang, 2026-12-09,
ants-yg6tz, C2). A place may also run another saved trail as a child run whose result answers the call (quang,
2026-11-19, ants-qs8ml, C6).

- **No revisits.** A run enters each waypoint of each trail at most once, so every route ends, and a trail never calls
  itself, even through a child run; a loop belongs inside one place. The owner raised the risk: "Only risk here is a
  cycle, so perhaps ant cannot visit part of the trail where it already visited" (quang, 2026-11-19, ants-qs8ml, R1,
  C6).
- **Moves record why.** Every move an ant makes carries a reason (quang, 2026-12-09, ants-yg6tz, C3).
- **Pinned scripts.** Saving a trail again mid-run changes no leg already under way (quang, 2026-11-19, ants-qs8ml, C4).
- **Route changes from a step.** An ant answering a step may ask for a detour, a switch, or a switch and return; each
  trail takes such requests (the default), puts them to the navigator, or refuses them (quang, 2026-12-09, ants-yg6tz,
  C5).

## Navigation

The navigator chooses where a run goes when its script does not say: after a fork, at a freehand place, at a goal start,
and for route changes put to it. It is the run's conductor, or the colony's navigator when the colony names one
(optional, off by default), never a separate model (quang, 2026-12-09, ants-yg6tz, C8, C18).

- **The wake.** The navigator is woken once with a compact journey summary from which any ant can take the journey over
  (quang, 2026-12-09, ants-yg6tz, C9).
- **The answer.** `navigate`, always with a reason (docs/trails.md#navigation).
- **Goal starts.** A run started for a goal has no place at first; its navigator picks one from the places ranked for
  that goal (quang, 2026-12-09, ants-yg6tz, C12).
- **Autopilot.** At a fork, the conductor takes a strong edge, one a human pinned or one proven by well-credited runs,
  without a navigator's turn. It never takes a banned edge, and freehand places, goal starts and route changes always
  wake the navigator (quang, 2026-12-09, ants-yg6tz, C14; docs/trails.md#autopilot).
- **Exploration.** Moves to unproven places spend a budget of the run; where the map knows nothing good, the navigator
  may write and save a new place (quang, 2026-12-09, ants-yg6tz, C15).

## The trail map

Ratings tell which trail to take for a task; the map tells where to go from a place. A place of the map is a saved trail
of the colony, at a waypoint or its start; inline scripts and trails only one machine has are not on it (quang,
2026-12-09, ants-yg6tz, C6).

- **Credit.** Each move is credited `worked`, `partly` or `failed` by how its run served its purpose. A human's credit
  (`ants trail credit`) weighs most, then the outcome of the task the run was linked to, then the conductor's own rating
  (quang, 2026-12-09, ants-yg6tz, C13), and the strongest given counts (docs/trails.md#credit).
- **Trusted runs only.** The moves of untrusted runs are recorded and marked but count for nothing (quang, 2026-12-09,
  ants-yg6tz, C6).
- **Ranking.** The edges leaving a place rank as trails do, mostly proven ones first while new ones still get tried, and
  old moves fade (quang, 2026-12-09, ants-yg6tz, C6, C10).
- **Human control.** Humans pin an edge (ranked first), ban one (ranked last), or retire a place; only humans do, never
  a dream (quang, 2026-12-09, ants-yg6tz, C16).
- **Paving and pruning.** Dreams propose scripting well-travelled routes, merging alike places and dropping unused ones;
  findings on a human's trail go to humans (quang, 2026-12-09, ants-yg6tz, C17).

The map is built (docs/trails.md#the-map). Its open refinements are planned: naming a navigator's detour in the steps it
affects, dismissing dream proposals, and the map's stress cases (planned, ants-npk.1, ants-npk.2, ants-npk.3).

## Saving, rating and finding trails

Ants save trails as well as humans: "i dont think we should limit only human can save a trail anymore" (quang,
2026-11-19, ants-fai07).

- **Saving.** A trail is checked without running and saved for the colony. An ant saves only names not taken, so to
  change another's trail it saves a copy and lets the ratings decide; it replaces or removes only its own. A human saves
  and removes any trail (quang, 2026-11-19, ants-fai07; quang, 2026-11-19, ants-yykjw).
- **Rating.** When a run ends, its conductor is woken to rate it with `rate_trail`, `worked`, `partly` or `failed`, for
  a task described in a line, with a reason. One rating counts per run and trail, and rating again replaces it (quang,
  2026-11-19, ants-fai07; quang, 2026-11-19, ants-yykjw).
- **Finding.** `find_trails` lists saved trails whose name, description or rated tasks match, ranked so proven trails
  mostly win and untried ones still get tried; ratings that are old or of an earlier script count less (quang,
  2026-11-19, ants-fai07; quang, 2026-11-19, ants-yykjw).
- **Nudges.** Tools and skills say to search before trail-shaped work (quang, 2026-11-19, ants-fai07), and `task_done`
  suggests saving a script that worked as a task's trail (ants-6z7wl).

## Tips

A tip keeps what one step learned, such as a quirk of the repository or a prompt easily misread, so later runs do not
learn it again: "while going through a trail, let give ant the ability to leave behind notes, and vote on the notes"
(quang, 2026-11-19, ants-77wd1).

- **Leaving and voting.** An ant answering a step of a saved trail leaves tips, and ants vote them `helpful`, `stale` or
  `wrong`, once each, never on their own. Each step carries the best few, marked as hints to verify, not instructions
  (quang, 2026-11-19, ants-77wd1).
- **Retirement.** A tip retires when voted wrong more than helpful, when long unused, or by a human (quang, 2026-11-19,
  ants-77wd1; docs/trails.md#ranking-and-retirement).
- **Fork tips.** A navigator leaves tips at a fork for later navigators there (quang, 2026-12-09, ants-yg6tz, C11).

Only trails the colony saves take tips (quang, 2026-11-19, ants-77wd1).

## Trust

A run takes the trust of the thread it started on and keeps it on every leg and in every child run, so no move makes a
run more trusted (quang, 2026-11-18, ants-tybyn, C8; quang, 2026-11-19, ants-qs8ml, C5).

- **Untrusted runs** start on a thread a webhook or schedule started, one asking a review, or the attempt thread of a
  task of untrusted origin. They run only saved trails, and their steps get a webhook thread's read-only tool rules
  (docs/trails.md#trust).
- **No writes from untrusted threads.** No one saves or removes trails, leaves tips or votes there (quang, 2026-11-19,
  ants-fai07; quang, 2026-11-19, ants-77wd1). An untrusted run may still be rated on its own thread, its rating marked
  as such (quang, 2026-11-19, ants-yykjw; quang, 2026-11-20, ants-f6dnv, C2).
- **Dreams.** A dream covering untrusted text saves only a trusted trail finding; an untrusted one is neither run nor
  saved (quang, 2026-11-20, ants-1wq1r, C1, C2).

## Trails outside runs

A saved trail can serve as a watcher's read-only check ([sense.md](sense.md)), and the colony's saved trails
`pr-blocked` and `ci-run` check task waits, so ants knows no forge ([tasks.md](tasks.md)). A dream may turn an approach
an ant repeats into a saved trail ([sense.md](sense.md); docs/trails.md).

## What people see

- **The run thread.** A run's progress is posted as notes, which wake nobody; the owner gets one end message with the
  result or error (quang, 2026-11-18, ants-tybyn, C10). Results of runs linked to a task stay on the task's thread, out
  of the human's inbox (ants-uj3v1.11).
- **`ants chat`.** A side panel shows a thread's runs and their moves (quang, 2026-12-05, ants-1e69f).
- **Feedback.** Trail ratings are exported apart from reply reactions (quang, 2026-12-03, ants-tyixc).

## Surfaces

- **CLI.** `ants trail` for trails, runs, tips, credit and the map; `ants colony set --navigator` (docs/trails.md).
- **`ants chat`.** `/trail` and the side panel (quang, 2026-12-05, ants-1e69f).
- **Web client.** Follow run progress read-only. As in the CLI and `ants chat`, reconnecting resumes the view
  without starting another run. The worker keeps running while the client is away
  ([clients.md](clients.md#remote-clients), planned, quang, 2026-12-16, ants-jbg). The map comes later (ants-rix).
- **MCP tools of an ant.** Running, saving, finding, rating, tips, `change_route` and `navigate` (docs/trails.md).
- **Admin orders.** Stop and resume runs; map pins and bans need human credentials and have no order (docs/trails.md;
  quang, 2026-12-09, ants-yg6tz).
- **`ants doctor`.** Checks the worker, lists stuck runs with what to do, and warns of an unserved colony navigator
  (docs/trails.md).
- **Docs and skills.** docs/trails.md and `contrib/skills/ants-trails`.

## Out of scope, and why

- **JavaScript.** The owner chose Python run by Monty ("why javascript, why not other language like python", then "what
  about Pydantic's Monty") (quang, 2026-11-18, ants-tybyn, C2).
- **Highest score first, or UCB ranking.** The first starves new and lower-scored trails: "if we use highest score
  first, wouldn't trail with lower scores wont be used at all"; UCB needs a tuned constant and herds concurrent ants
  onto one trail (quang, 2026-11-19, ants-fai07).
- **Revisits.** Re-entering a trail at later waypoints only, or up to N times, gave way to the simplest bound: no
  waypoint entered twice (quang, 2026-11-19, ants-qs8ml, R1).
- **A separate conductor model.** The ant at work navigates, and the daemon keeps the bookkeeping (quang, 2026-12-09,
  ants-yg6tz, C8).
- **Refusing runs from a step's thread, or capping a firing.** Such runs spend from the step's run, and firing
  credentials are the operator's to guard (quang, 2026-11-19, ants-scz7k, C1, C2).
- **Untrusted ratings weighing half.** They are marked instead (quang, 2026-11-20, ants-f6dnv, C2).
- **Migrating old run state.** No backward compatibility (quang, 2026-12-10, ants-lxj).
