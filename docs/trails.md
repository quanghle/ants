# Trails

A trail is a Python script that coordinates several ants and humans over time. A conductor, the ant a run is started
on, has its daemon run the script; each `agent()`, `human()` or `trail()` call of the script is a step (a message the
conductor sends on a fresh thread, or a child run of a saved trail), and the run waits for its answer without a
process, surviving restarts. The script's code, not a model, decides which ant takes each step, how many steps run at
once and how their results merge.

A trail is made of described places, and a run moves between them: where the script knows the next place it goes
there, and where it does not, the run's navigator, an ant, chooses, giving a reason. Every move between places of the
colony's saved trails is an edge of one map, credited with how the run served what it was for, so small saved trails
join over time into a map that tells a navigator where runs went well from each place
([The trail map in short](#the-trail-map-in-short)).

This document says what a trail is, how runs start, route, report, stop and resume, how they are navigated, what they
may spend and trust, the tips their steps share, the map their moves make, and where they are kept. How to write one
is in the authoring guide,
[contrib/skills/ants-trails/SKILL.md](../contrib/skills/ants-trails/SKILL.md); how each part works is in
[architecture.md](architecture/trails.md#trail-workers) (workers) and [architecture.md](architecture/trails.md#trails) (the
daemon's part), and every command and setting in [cli.md](cli.md#commands) and [config.md](config/trails.md#trails).

## HTTP and live progress

The CLI and Web use the same signed colony routes. `GET /v1/colonies/{c}/trails` lists saved trails;
`GET`, `PUT` and `DELETE /v1/colonies/{c}/trails/{name}` read, save or remove one. Detail returns the
stored revision as `ETag`; an absent trail is `404`. `GET /v1/colonies/{c}/trails/{name}/tips` lists live
tips by rank; `all=true` includes retired tips after them, and `key` selects an exact tip key. The page supports
`cursor` and `limit`. Each item flattens the tip record and includes `status`, `live`, `older_script`, `score`,
`last_used`, `helpful`, `stale`, `wrong` and `votes`. The current saved script determines older-script status;
an unsaved trail has no current script. `POST /v1/colonies/{c}/trails/{name}/tips/{id}/retire` retires one as a human, with optional
`writer` when different ants left tips of that id. `GET /v1/colonies/{c}/trails/{name}/ratings` lists
the conductor ratings, latest first. `GET /v1/colonies/{c}/trail-runs` lists runs;
`GET /v1/colonies/{c}/trail-runs/{id}` reads one and returns its JetStream revision as `ETag`.
`POST /v1/colonies/{c}/trail-runs` starts a run; `/trail-runs/{id}/stop`, `/resume` and `/credit`
take the corresponding `TrailRequest`. `POST /trail-runs/{id}/rate` takes `TrailRateRequest`; only the
conductor may rate its ended or stopped run. Ratings replace earlier ones, and a conductor's own map
credit never replaces a stronger human or task credit.
Chat reads each distinct trail's ratings once, across all cursor pages, for `/trail runs`; the `RATED` column
shows each run's outcome. Saved trail detail shows its ratings; run detail shows its conductor's ratings when public
trail ratings are available. Chat reads the public run journal, pending and queued calls and children. `/trail map PLACE`
reads a selected place's description from the saved trails list and its live fork tips from the place route; its
proposals come from the whole-map route, including when the place's trail was removed. The saved trails list supplies
descriptions of the places shown, and only the selected place needs a place read for fork tips. A 404 for fork tips
warns when that list contains the selected place; an absent place in a successfully read saved list is optional, as
is a missing place when that list itself failed and already warned. Removed or unknown places have no place detail
and do not hide retained edges or proposals. Bare `/trail map` reads all proposals, including places without edges;
`/trail map --outcome OUTCOME` reads proposals touching the places of matching edges. Failed evidence reads warn
explicitly rather than appearing empty; an empty result omits those sections. Chat also reads ranked tip votes and
retired tips from their public route; if a fork tip's votes are missing from that ranked response, it warns.
Run detail shows the spend of its step threads and the details of a held route change when the run waits for its
navigator. It warns explicitly when either cannot be read, rather than displaying empty spend or route details.

`GET /v1/colonies/{c}/trail-runs/{id}/journal` returns the answered calls in call order, also after a run
finishes; `/pending` returns calls waiting for answers, those queued for room and held route changes, empty after
completion; and
`/children` returns the children of that conductor and parent. Journal and children accept `cursor` and `limit`.
The service never returns the opaque interpreter session or dump. All three reads use the same device rights as
the run header, including read-only Web access, and return `404` for unknown runs.

`GET /v1/colonies/{c}/threads/{t}/trail-runs` reads the runs and steps of a thread opened after the steps
ran, not just progress heard while it was open. The ordered `items` always begin with that thread, even when empty;
nested step threads follow up to three runs deep. An item has `thread`, `runs` and `steps`; the root also has
`step_of` when it is a step's own thread. The service discovers conductors from the thread's stored markers and
unfinished-run indices. Read it again when `trail-runs` or a step's status tells of a run on that thread; it adds no
SSE scope. The same roles and `TrailsRead` capability as other trail reads apply. Unavailable storage is `503`, not
an empty result. Chat uses the steps recorded for this run on its thread and reads `GET …/spend?thread=T` for each
step thread. It sums total spend across those threads and their ants, including ants asked on them, without counting
other runs' threads or child runs' steps. Ants asked by agent() calls that counted no spend are named separately.

`GET /v1/colonies/{c}/trail-map` lists ranked edges and retirements; `from` (or `place`) selects a place
or `start`, and `outcome` filters by the outcome the place ended with. The page uses `cursor` and `limit`;
edges of removed trails remain listed and marked `removed` until they fade.
`GET /v1/colonies/{c}/trail-map/places/{place}` reads a saved place's description, up to five live fork tips
and matching dream proposals. It optionally takes `outcome`, validated against the saved place; a place of an
unsaved trail is `404`, and invalid place or outcome selectors are `400`.
`GET /v1/colonies/{c}/trail-map/proposals` lists all dream proposals when no selector is given, including proposals
for saved or removed places with no recorded edges. `from` (or `place`) includes proposals touching the selected place
even without edges; `outcome` alone scopes by the endpoints of matching edges, and no matching edge means no proposals.
With both selectors, the selected place and the endpoints of matching edges apply. The page takes `cursor` and `limit`
(1–1000); each item carries the proposing ant, dream and standing (`state`, `reason`, `since` and `humans`). Missing
or failed map storage is `503`, not an empty success.
`PUT /trail-map/edges/{id}` takes `TrailMapMarkRequest`: `mark` is `pinned`, `banned` or null (unpin).
An edge no run took may be named with `new` and explicit `edge` or `to`, optional `from` and `outcome`,
or posted to `/trail-map/edges`.
`PUT /trail-map/places/{place}` takes `TrailMapPlaceRequest`: `retired: true` retires, `false` restores;
the field is required. The `/pin`, `/ban`, `/unpin`, `/retire` and `/restore` POST aliases also work without
a body. The place aliases accept `TrailMapPlaceActionRequest`: `why` alone suffices, and an explicit `retired`
must agree with the action. Human/admin credentials
may mark edges, retire places or tips; Web reads but cannot mutate them. Mutations carry a UUID as `Idempotency-Key`; an
identical repeat returns the stored answer, and different bytes under that key are refused.
The HTTP chat reads ranked tips, including votes and retired tips when `--all` is given; the default lists live tips
only and reports no live tips when none are returned. A run's pager shows its header, journal, pending and queued calls,
children and ratings when available.

`GET /v1/colonies/{c}/events?stream=ID&scope=trail-runs&scope=trail-run%3AID` is a signed SSE
stream. The first scope covers run records and progress; the second filters to one run. A fresh open
sends snapshots, followed by changes. The service keeps the conductor's step, phase, leg, navigation
and end updates as `trail_progress` entities alongside `trail_run` records; unrelated ant status is
not forwarded. Conductors publish those updates to a durable JetStream subject; the service acknowledges
each only after writing it to the runs bucket, so events emitted while the service is down are recovered
and failed writes are retried. `ants init` adds the subject to an existing `ANTS` stream without dropping
its other subjects; renew ant and leaf credentials to the current permissions version before using it.
Reopening with `Last-Event-ID` replays changes after the scoped position within 24 hours.
When a cursor is stale or its source changes, `resync_required` precedes a fresh snapshot. Reconnecting
resumes the view and never starts another run. The Web follows read-only; it does not gain control
rights from a stream.

## Trails, skills and sense

- **A skill** tells one ant how to do something: instructions the ant follows turn by turn, its intermediate results in
  one context window.
- **Sense** is an ant's memory ([sense.md](sense.md)): its identity, memories and work, learned by the ant itself. No
  trail's script, tip or rating enters it; a memory may name a saved trail to take, and stays judged by its own votes.
- **A trail** is a script a conductor's daemon runs, coordinating several ants and humans over time: its plan lives in
  code, its intermediate results in script variables, each step in a clean context. Trails are colony-wide, written
  by humans or ants, and handed to ants: no ant's sense learns a trail, while [the map](#the-map) learns from the
  runs' outcomes which places lead where.

Write a trail when work splits into many steps that each deserve a fresh context, when findings need a verifier other
than their author, when discovery must repeat until it runs dry, or when a human must approve a step mid-run. For a
task one ant finishes on one thread, send a message instead.

## The trail map in short

- **Places** ([Places](#places)). A place is a saved trail entered at one of its waypoints, `triage@classify`, or a
  trail without waypoints at its start, `fix`. Each is described for the ant choosing where a run goes: what it is
  for, what it takes and the outcomes it may end with. A scripted place runs an `async def` of the script; a freehand
  place gives instructions its navigator follows in its own turns.
- **Moves** ([Routes](#routes-goto), [Forks](#forks-fork), [Moves](#moves-change_route)). A place ends its leg by
  returning, which ends the run with its result; by `goto()`, a scripted move to the next place; or by `fork(outcome)`,
  leaving the next place to the navigator. An ant answering a step may ask the run for a detour or a switch with
  `change_route`. Each leg records the move that entered it: its kind, who made it, why, and the outcome of the place
  left. A run enters each place once, so every route ends.
- **The navigator** ([Navigation](#navigation)). The run's conductor, or the colony's navigator when its settings name
  one. It is woken at a fork, at a freehand place, for a run started for a goal, and for a route change its trail puts
  to it, with a compact summary of the journey so far (at most 4 KiB), the place, the map's edges from there and the
  tips left at that fork. It answers with `navigate`, always giving a reason.
- **The map** ([The map](#the-map)). Every move between places of the colony's saved trails is an edge, credited with
  how its run served what it was for: a human's credit weighs most, the outcome of the task the run served next, the
  conductor's own rating least. `find_trails(from, outcome)`, `ants trail map` and every navigator's wake rank the
  edges leaving a place by a draw over their credits; humans pin and ban edges and retire places.
- **Goal starts, autopilot and exploration** ([Goal starts](#goal-starts), [Autopilot](#autopilot),
  [Exploration](#exploration)). A run may start for a goal, its navigator choosing the first place. At a fork, a
  strong edge, pinned or well credited, is taken without a navigator's turn. A navigator's moves to places no credited
  edge leads to spend a small explore budget, and where the map knows nothing good the navigator is asked to explore.
- **Paving and pruning** ([Paving and pruning](#paving-and-pruning)). Dreams offer to script freehand places and routes
  that runs take often with good outcomes, to merge places alike and to drop places no run enters; the colony's
  navigator proposes those on trails humans saved to humans, and `ants trail map` shows the open proposals.

Over time, detached trails written by humans and ants join through the moves their runs make, and a run may start at a
place with no fixed route, going wherever the outcome of each place and the map's record lead.

## The script

A trail is a `.py` file in [Monty](https://github.com/pydantic/monty)'s subset of Python whose first statement is a
literal `meta`, read without running the script:

```python
meta = {"name": "review", "description": "Reviews each changed file", "phases": ["review", "report"]}

phase("review")
reviews = await parallel(*[agent(f"Review {path} in {args['repo']}.", capability="rust") for path in args["files"]])
phase("report")
{"reviews": reviews}
```

Args:

```json
{"repo": "/src/app", "files": ["src/main.rs", "src/lib.rs"]}
```

The script runs top to bottom with `await` allowed at the top level; the value of its last expression, which must be
JSON, is the run's result (a trail with [waypoints](#places) returns it from one). It reaches the host only through
these names:

| Name | What it does |
|---|---|
| `await agent(prompt, ant=None, capability=None, team=None, schema=None, label=None, tips=None)` | One step: `prompt` to the ant `ant` names, to an ant other than the conductor advertising `capability` (picked as `route` picks one), to the lead of the team `team` names (the step carries the team, as a message to a team does, and a team with no lead, nor any above it, no such team or a directory that cannot be read raises), or to the conductor itself: at most one of `ant`, `capability` and `team`, the call raising given two. Returns the reply's text, or with `schema` (a JSON Schema, of which `type`, `properties`, `required`, `items`, `enum` and `additionalProperties: false` are checked, any other keyword passing unchecked) its JSON: the whole reply when it is JSON, else the last JSON object or array in it that matches, as a harness's reply runs together the remarks a turn makes around its tool calls, before and after the answer; asked for again at most twice on a mismatch. `tips` is the step's tip key ([Tips](#tips)). |
| `await human(questions)` | One step: asks the run's owner, else the default human, 1 to 4 questions as `ask_human` does, its assistant first ([Trust](#trust)); returns the answer's text. |
| `await trail(name, args=None)` | One step, answered by a child run of the saved trail `name` with `args` as its input; returns its result ([Child runs](#child-runs-trail)). |
| `await goto(trail=None, at=None, state=None, outcome=None, reason=None)` | Ends the leg where called and goes on in `trail` (this one without it) at waypoint `at` (its start without it) with `state` as `args`, the route recording the move with `outcome`, one its place declares, and `reason`; returns only by raising ([Routes](#routes-goto)). |
| `await fork(outcome, state=None)` | Ends the leg where called at a fork, with `outcome`, one its place declares, for the run's navigator to choose the next place, `state` its `args`; returns only by raising ([Forks](#forks-fork)). |
| `phase(title)`, `log(text)`, `print()` | Notes on the run's thread; never wait. The calls made after `phase(title)` are in that phase, until the next one; `phase("")` ends it. The record keeps a phase's first 1000 characters, a step's phase its first 200. |
| `args` | The leg's JSON input (`None` without): the run's input on its first leg, the goto's `state` on later ones. |
| `await parallel(*coroutines)` | All results in argument order once every coroutine has finished (`asyncio.gather`). |
| `await pipeline(items, *stages)` | Each item through the async stages on its own pace; the last stage's results in item order. |

A step that fails raises `RuntimeError` where it is awaited: an `ant=` naming a human or no valid ant name, a
`capability` no ant but the conductor advertises, a `tips` key that is not one line of 1–120 characters, malformed
`human()` questions, a reply still off its schema after
two re-asks, a step's message withdrawn from its recipient's queue (`<ant> never answered`), an unknown saved trail,
`args` over 64 KiB, an ancestor-trail cycle or a failed child run in `trail()`, or the run's step limit
reached. A step to an ant no daemon serves waits in that ant's queue, as any message does, until the run ends or a
human stops it. An exception the script does not catch fails the run with its traceback, lines numbered as in the
file (`trail.py`).

With [worktrees](config/worktrees.md#worktrees) on, each step's thread works in a checkout of its own, from the repository's
`HEAD`, so a step does not see the commits of the steps before it. A reply whose thread's branch holds commits ends with
`[ants] Branch NAME holds N commits not in the repository's HEAD or REMOTE/BRANCH.` (the default remote's default
branch as last fetched, such as `origin/main`; `HEAD.` alone without one); the latest such reply to an `agent()` step
sets the run's work branch, kept in its record (`ants trail show RUN --json`, `work_branch`) and by its child runs, and each
`agent()` step sent after it ends with `[ants] The work so far is on branch NAME, in the repository of ANT: this step
works in a checkout of its own, so merge NAME to build on it.` A run an ant starts with `run_trail` from a thread whose
branch holds such commits starts with that branch as its work branch, the ant's own, so its first steps name it too.
The reply text a script gets keeps the `Branch` line.

Each JSON value a run takes or makes nests at most 100 lists and dicts (arrays and objects): a run's args deeper are
refused at its start, a call's arguments deeper (a goto's `state` among them, one level down) raise `TypeError` where
the call is made, a deeper result fails the run, a reply to a `schema=` step nested deeper does not match and is asked
for again, and any other answer nested deeper raises `RuntimeError` where it is awaited.

The script runs sandboxed: no files, environment, network, subprocesses or sleep; the clock reads the leg's start time
on every call and `random` is seeded once per leg, so the same answers make the same calls. The authoring guide
covers the API, the sandbox, the bundled modules, patterns and complete example trails, each run by the repository's
tests (`crates/ants-node/tests/trail_guide.rs`); the `run_trail` tool's description carries a short version of it.

A saved trail can also be a watcher's check ([sense.md](sense.md#watchers)): the ant's daemon runs it on an interval in
a one-shot worker, outside any run, for at most the watcher's `limit_seconds`. Such a script makes no step and writes
no note: `agent()`, `human()`, `trail()`, `goto()`, `fork()`, `phase()` and `log()` raise `RuntimeError`. It reads instead
through `command(cmd)`, `read_file(path)`, `bd(*args)` and `thread(id=None)`, which raise in any other run, and returns
`{"output": str, "done": bool}`.

## Places

A trail is made of places, where a run can be: the trail entered at one of its waypoints, or a trail without waypoints
at its start. A place is described for the ant choosing where a run goes next, which reads its description, what it
takes and its outcomes, not its script. A trail's meta may declare up to 32 `waypoints`, a dict literal of places by
name, in order, the first the trail's start. Each place is a dict literal of:

| Key | What it holds |
|---|---|
| `description` | Required: what the place is for, one line of 1–1000 characters. |
| `takes` | What the state entering the place holds, one line of at most 1000 characters. |
| `outcomes` | How the place may end: at most 16 outcomes by name (1–40 of letters, digits, `-` and `_`), each with what it means in one line of at most 1000 characters. [`fork()`](#forks-fork) ends a leg only at one of them. |
| `freehand` | For a freehand place: instructions of 1–4000 characters, lines and tabs allowed. |

A scripted place names a top-level `async def <name>(state)` of the script, which takes the leg's input and returns
the leg's result. A freehand place names no def: the run's navigator, an ant, works it in its own turns, following its
instructions, then leaves it with `navigate`, naming the outcome it ended with ([Navigation](#navigation)). A run
starting at a freehand place, or a goto() or route change entering one, waits there on its navigator.

A run of a trail with waypoints starts at its first, a [`goto()`](#routes-goto) enters it at any. The top level of
such a trail holds only its meta, imports, definitions and constants, its steps in its waypoints: a top-level `await`,
`if`, loop or expression fails the check, as does an `await` in a def's decorators, defaults or annotations or in a
class's decorators, bases, keywords or body, all computed at the top level.

A trail without waypoints is one place, its start, described by the meta's `description`; its meta may declare that
place's `"outcomes"` beside it, a dict as a waypoint's. A trail with waypoints declares outcomes on each, none in its
meta's own. The checks of `ants trail save`, `save_trail` and every run's start name what fails them, as
`meta's waypoint "report" lacks a description saying what the place is for` or
`meta's waypoint "report" is a freehand place, which names no def`; everything in a meta is a literal, and a place
takes no other key.

```python
meta = {
    "name": "triage",
    "description": "Triages an issue",
    "phases": [],
    "waypoints": {
        "classify": {
            "description": "Tells a bug from a question",
            "takes": "issue, its number",
            "outcomes": {"bug": "the code misbehaves: a trail fixing bugs takes it", "question": "answer takes it"},
        },
        "answer": {
            "description": "Answers the question an issue asks",
            "takes": "issue, its number",
            "outcomes": {"answered": "the answer is posted on the issue"},
            "freehand": "Answer the question of the issue from the repository's docs, in a comment on the issue.",
        },
    },
}

async def classify(args):
    kind = await agent(f"Is issue {args['issue']} a bug or a question? Answer bug or question.")
    if kind.strip() == "bug":
        await fork("bug", state=args)
    await goto(at="answer", state=args, outcome="question", reason="a question is answered freehand")
```

Args:

```json
{"issue": 413}
```

`classify` forks on a bug, leaving the run's navigator to choose where it goes, a trail fixing bugs that the map ranks
by how earlier runs went from `triage@classify` after `bug`; a question it takes on to `answer` itself, by a `goto()`
naming the outcome and why, where the navigator answers the question in its own turns. Only places of the colony's
saved trails are places of [the map](#the-map): an inline script, or a trail only the conductor's machine has, is none.

## Saved trails

`ants trail save FILE` checks a file, without running it, and saves it for the whole colony in `ants_trails` under its
meta's `name` or `--name`: 1–64 of `a-z`, `0-9` and `-`, not starting with `-`, not a UUID (meta's own `name` may
also hold capitals and `_`, needing `--name` then). A saved trail's script holds at most 256 KiB, its description one
line of at most 1000 characters, at most 32 phases of one line of 1–120 characters each (no control characters or characters
reordering text in a description or phase), and at most 32 places, each within the bounds of [Places](#places).
Every ant and human reads the saved trails.

`ants trail` prints the text scripts, ants and savers wrote (descriptions, phases, labels, prompts, answers, results
and errors) on one line each, a result or error of several lines indented under its own, with control characters and
those reordering text left out; `--json` gives them as written.

Humans save and remove any trail. An ant saves one with `save_trail` ([Starting a run](#starting-a-run)), from a script
or from a finished run of an inline script it conducted, under the same checks, and under a name neither the colony nor
the conductor machine's `~/.ants/trails` has a trail of. It replaces only a trail it saved, and only with `replace`, and
removes only one it saved, with `remove_trail`; it does neither from an untrusted thread ([Trust](#trust)). Ant
credentials write no saved trail: with authentication, `ants keeper` saves and removes them for ants, checking each is
the ant's own and that the run it is saved from is a finished run of that script in the ant's own run records
([auth.md](auth.md)), so both tools need it running. A saved trail records who saved it, a human or an ant, and the run
an ant saved it from; a human saving under a taken name replaces the trail, an ant's included, and
becomes its saver.

Trails also come from dreams ([sense.md](sense.md#dreams)): from findings on the trail map, paving a freehand place or a
route runs take often with good outcomes, merging places alike or pruning places no run enters
([Paving and pruning](#paving-and-pruning)), and from a sage's findings. A sage's finding of kind `trail` tells of a multi-step
approach the ant took again and again across its threads, cites those threads, and outlines a saved trail taking its
specifics as args (name, description, args with an example each, phases), without a script. The ant applies it on the
dream thread by writing the script, trying it with `run_trail` where a run is safe, saving it with `save_trail` naming
the finding in `finding`, and naming the trail in the `trails` of the finding's `sense_dream` verdict. A `trail`
finding marked untrusted, resting on text from outside, is neither run nor saved: the ant's prompt says so and tells how
to apply a trail finding only when a trusted one is among the findings, and the ant answers it rejected or deferred.
Such a save counts as one of the dream's 20 writes; it is refused when the finding rests on untrusted text, when the
dream covers untrusted text and the finding is no `trail` finding ([Trust](#trust)), or when a saved trail other than
the one saved already serves the task the finding suggests (`find_trails` would show it with more ratings worked than
failed): the finding is then rejected naming that trail. To spare such findings, the
sage's packet lists the colony's saved trails, their descriptions and ratings, and the sage's track record counts an
applied `trail` finding as holding only while its trail stays saved and is rated failed no more often than worked.

A conductor's daemon also finds trails in `~/.ants/trails/<name>.py` on its machine, and the CLI lists and runs the
`.py` files of the CLI machine's `~/.ants/trails` by the same name, the file's, whatever its meta's `name`. On a name
both have, the colony's trail runs, so every conductor runs the same trail by that name. When the colony's trails
cannot be read, a conductor runs no trail by name and names the error; a bus that keeps no saved trails leaves the
machine's trails running.

```sh
ants trail save review.py               # check and save for the colony; replaces a trail of that name
ants trail list                         # the colony's trails, then this machine's, with their ratings
ants trail show review                  # meta, source, latest ratings and script
ants trail rm review                    # the colony's only, with its tips and ratings: a local file stays until deleted
```

In `ants chat`, `/trail list` and `/trail show NAME` show what `ants trail list` and `ants trail show` print, in the
pager.

## Starting a run

A run is started three ways; each names a conductor, an owner and a thread to report on:

- **`ants trail run`** (human credentials): a saved trail by name, or a `.py` file checked and sent inline (a local
  trail is sent inline too, as the conductor may run on another machine). `--args` is the script's JSON `args` (at most
  64 KiB). The conductor defaults to where `ants ask` without `@ant` goes, the human's assistant, else the messenger;
  `--ant` names another. The run reports on `--thread` (an id, a unique start of one, or `last`) or a new thread,
  and is owned by the human. The command prints the trail, conductor and thread and what the run may spend, then asks
  `Start the run? [y/N]`; without a terminal on stdin and stderr `--yes` is required. `--follow` then follows the run
  until it ends, exiting 0 once it is done and non-zero once it has failed or stopped, or once it is past its wall time
  with its record unchanged for 2 minutes, as no daemon conducts it any more; records that stay unreadable for a minute
  after the last read that held, whether reads fail or get no answer, end the following with exit 3. `--json` prints
  `{"run","conductor","thread"}`; a start declined with `--json` prints nothing on stdout and exits non-zero.
  `--goal TEXT` in place of the trail starts a run for a goal, its first place left to its navigator ([Goal
  starts](#goal-starts)); the summary then shows the goal.

  ```sh
  ants trail run review --args '{"repo": "/src/app", "files": ["src/main.rs"]}' --steps 100 --follow
  ants trail run ./draft.py --ant dev-a --thread last --yes
  ants trail run --goal "triage the new issues" --explore 1 --yes
  ```

  In `ants chat`, `/trail run NAME [@ANT] [--steps N] [--at-once N] [--turns N] [--wall DUR] [--explore N]
  [--autopilot on|off] [--thread THREAD] [ARGS]` does the same for a saved trail, and `/trail run --goal GOAL [@ANT]
  [options] [ARGS]` for a goal, `--thread` also taking `here` for the thread open or selected: it shows the same
  summary over the view, and `y` starts the run ([cli.md](cli.md#ants-chat-command-bar)).

- **`run_trail`**, an MCP tool of ants ([architecture.md](architecture/mcp-tools.md#mcp-tools)): the calling ant conducts a run of
  a saved trail (`name`), of a script of its own (`script`) or for a `goal` ([Goal starts](#goal-starts)), exactly one
  of the three, with `args`, on the current thread, owned by the thread's owner, under `limits` (`{"steps", "at_once",
  "turns", "wall", "explore", "autopilot"}`, as [Limits](#limits) names them; each left out takes its default). It returns the run's id at once, or with `wait: true` the run's result or error, waiting up to `timeout`
  (default `5m`, at most `30m`), else the run's id while the run goes on. A run's end invites the ant to rate it: the
  waited answer carries the `rate_trail` line and the same turn-end guidance as the invitation, else the end wakes the
  ant with a message of its own. A live task attempt of the conductor on that thread asks for `task_done`, `task_wait`
  or `task_release` after rating; `complete` alone is not a task declaration. On other threads, the ant ends with
  `complete`: nothing needs a reply. When the task cannot be read, the result or error and rating invitation still
  arrive, with guidance to declare a task if the thread holds one and otherwise end with `complete`
  ([The run thread](#the-run-thread), [Rating and finding
  trails](#rating-and-finding-trails)). For a `script` whose meta
  description matches saved trails rated worked more often than failed, the answer adds `Saved trails with good records
  for such tasks: NAME (N worked, N partly, N failed), …; run_trail(name: …) runs one.`, naming up to three.
  `trail_status` tells the ant how a run it conducts stands (an ended one's with the `rate_trail` line), or lists those
  not ended, and `stop_trail` stops one ([Restarts, stops and resumes](#restarts-stops-and-resumes)). An ant answering
  a step asks the step's run to change its route with `change_route` ([Moves](#moves-change_route)). The tools are
  offered only while the bus keeps trail runs.

  Starting a saved trail without `wait` hands work to its steps. The answer tells the conductor to park a task on
  this thread with `task_wait` (a `time` wait if no other wait applies), end the turn and let the trail drive the work;
  it must not edit or test the task in parallel. Steps sent to the conductor itself wait for its current turn to end.
  To take over by hand instead, call `stop_trail` before working on the task. Opening the trail gate does not hand work
  back from an active saved trail.

  A run an ant starts with `run_trail` while answering a step spends from the step's run, within the step's grant
  ([Limits](#limits)): the step carries the grant (steps, turns, the end of its run's wall time) and the saved trails
  on its run's route and its ancestors'. The answering ant's daemon cuts each run started answering the step to what
  the grant leaves after the runs it already started answering it (the limits of those still running, the spending of
  those ended or stopped), refuses one with nothing left (`the step this thread answers has no steps left for a run
  started answering it: …`) and refuses a trail on that route (`trail NAME is on the route of run RUN, whose step this
  thread answers (ROUTE): …`). It tells the step's conductor what those runs spent in all, and how many still run,
  with each reply to the step and with a `run_spent` notice on the step's thread as each of them ends or stops, sent
  again until stored, a restart included; the conductor charges the part not charged before to the step's run and its ancestors, as it charges a child run's, so
  a message delivered twice charges once. Which runs answer a step is kept in the answering ant's records
  (`<ant>.answering.<thread>`), so a restart of its daemon tells all they spent. A human's resume of such a run stays
  within what the grant leaves after the other runs answering the step, and is refused when that leaves it nothing
  beyond what it spent. `run_trail`'s answer names the run it spends from, and so do `trail_status` and `ants trail
  show` (`started answering call N of run RUN of ANT, spending from that run's grant of S steps and T turns`).
  Neither `trail()` nor a run started answering a step takes a trail on the routes it spends from. Such a run takes a
  `reason` (1 to 500 characters, else refused: `a run started answering a trail step takes a \`reason\`: …`), and
  its ant's daemon tells the step's conductor of it in a `route_change` notice on the step's thread, so the step's run
  shows it on its route as a detour of that ant's ([Moves](#moves-change_route)); the run still spends from the grant
  alone, not as a step of the step's run.

  A run an ant starts with `run_trail` from the thread of a live attempt of its own at a [task](tasks.md#attempts)
  counts as the attempt's trail, whatever its end: as the run starts, before `run_trail` answers, the ant's daemon
  links its id to the attempt in the task's log (`attempt_trail_run`, under the attempt's fence, through the keeper),
  and the answer adds `It is linked to the live attempt at task TASK on this thread, as its trail.` The child runs a run
  starts with `trail()` count through it, as only the run started on the attempt's thread is linked; a run started from
  any other thread, a step's thread included, counts for no attempt. A link the keeper refuses, or one that cannot be
  asked, leaves the run going and the answer explains why no link was made. A replacement attempt, including a reopened
  review, needs a fresh run even on the same thread: an older turn still running cannot authorize it, and a run that
  turn starts is not linked. When the keeper names a live replacement, the refusal gives its fence and tells the old
  turn to finish before calling `run_trail` from a fresh turn on the task's thread.
  A named task wake checks its fence in the task log; an ordinary message uses the latest queue entry and cannot bind
  a replacement while that entry still names the old fence. Development stays blocked on a required attempt until a
  run from its live fence links, or, for a task of untrusted origin only, `task(action: "no_trail", reason: "...")`
  records a skip before work.

  Once an inline script works and its steps will recur, **`save_trail(name, script?, run?, replace?, finding?)`** saves
  it for the colony as the ant's: a `script`, or the script of a finished `run` of an inline script the ant conducted
  (done or failed), recorded as the trail's source. A run of a saved trail is refused, as that trail is saved already.
  Nothing saves a script by itself. `task_done` done on a task of trusted origin suggests it when the runs linked to the
  attempt all ran scripts of the ant's own, naming the latest that ended done, unless the ant saved a trail since that
  run started, the colony has its script saved, or a saved trail already serves such tasks.
  A save rates nothing: a `rate_trail` of the source run made after it rates the saved trail too, as the answer says.
  The script is checked as `ants trail save` checks a file, not run, and every ant then runs it by name. A name a human
  or another ant saved is refused, so a changed copy goes under a new name; the ant's own is replaced only with
  `replace: true`. On a dream's thread, `finding` names the dream finding the save answers
  ([Saved trails](#saved-trails)). **`remove_trail(name)`** removes a trail the ant saved, refusing one a human or another ant saved
  and a name only `~/.ants/trails` holds. It leaves the trail's [tips](#tips): a trail saved later under that name
  inherits them, ranked as of an older script. Runs already started keep the script they started with.
- **A schedule** with `trail = "NAME"` in place of `text` ([config.md](config/schedules.md#schedules)): each firing sends `ant`,
  the conductor, a message `Scheduled run of trail NAME.` carrying the trail and `args` (a TOML table); its daemon
  starts the saved trail on the firing's new thread instead of prompting the ant (with `goal = "TEXT"` in place of
  `trail`, `Scheduled run of the goal "TEXT".` starts a run for the goal, [Goal starts](#goal-starts)), owned by the schedule's `owner`, under
  the message's id as run id, so a redelivered firing starts no second run. A run that cannot start, such as for an
  unknown trail, is told to the thread's owner there. The entry's `limits` table (`steps`, `at_once`, `turns`, `wall`,
  `explore`, `autopilot`) sets what each run may spend, the firing carrying them; a limit left out takes its default, and one of 0 or over its
  maximum fails config loading. Such a run is untrusted ([Trust](#trust)).
- **A webhook** with `trail = "NAME"` ([webhooks.md](webhooks.md#trail-runs), `ants webhook add --trail NAME`): each
  event sends `ant`, the conductor, a message `Run of trail NAME for an event of webhook WEBHOOK.` carrying the trail,
  its `args` with the event's text added as `args.text`, and its `limits`, started as a schedule's firing is, once per
  event. Such a run is untrusted too.

  ```toml
  [[schedule]]
  name = "weekly-review"
  creds = "~/.config/ants/auth/weekly-review.creds"
  cron = "@weekly"
  ant = "lead"
  owner = "alice"
  trail = "review"
  args = { repo = "/src/app", files = ["src/main.rs"] }
  limits = { steps = 100, wall = "2d" }
  ```

The conductor refuses limits over the maxima, a script over 256 KiB and args over 64 KiB; a run's id is a UUID.

## Child runs: trail()

`await trail(name, args=None)` is a step answered by a child run of the saved trail `name` (the colony's, else the
conductor's `~/.ants/trails`; never an inline script), started at its start with `args` as its input. The conductor
runs it as the parent's, with the parent's owner and origin, on a spin-off of the parent's thread, the step's thread,
labelled `trail <name>`. Its steps and turns count against the limits of the root run, the run no other run started,
and it ends within the wall time its parent has left. The result of its route answers the call; a child that fails
raises `RuntimeError: trail <name> failed: <error>` there, which the script may catch. A trail on the route of a calling
run (the caller, its parent, and so on up to the root), whichever of its legs entered it, is refused: no trail calls
itself, not even through a goto(). A call that starts no child run, refused so or naming a trail not saved or
one that does not compile, raises `RuntimeError` naming why and counts as no step.

Stopping or ending a run stops its children, and resuming it resumes them: those stopped, and those that failed on a
limit, whose errors then no longer answer their calls, so a run failed on its child's limit resumes with that child,
as the run would on that limit of its own. A call whose child run left no record starts a child anew, from its start, its error no longer
answering the call either. A child tells its start and end in the notes of its own thread, messaging no one; its end
note points to resuming its parent.

## Routes: goto()

A run's route is the legs it went through: the first enters the place the run started at, each later one the place a
move led to, and the result of the leg that ends is the run's. A place ends its leg in one of three ways: it returns,
ending the run with its result; it moves on with `goto()` to a place its script names; or it forks with
[`fork()`](#forks-fork), leaving the next place to the run's [navigator](#navigation). An ant answering a step may also
ask the run to move, with [`change_route`](#moves-change_route).

Each leg records the move that entered it (`via` in the run record's leg, [Storage](#storage)): its kind (`start` for
the first, `goto`, `fork`, `switch`, `return` or `detour`), who made it (the script, an ant, a human or the conductor's
autopilot), its reason, and the outcome of the place left. A reason is required of every move an ant makes and
optional for a script's goto(). Each move between places of the colony's saved trails is also an edge of
[the map](#the-map).

`await goto(trail=None, at=None, state=None, outcome=None, reason=None)` ends the run's leg where it is called and
starts the next: in the trail `trail` names, else the leg's own, at its waypoint `at`, else at its start (its first
waypoint), with `state` (JSON, at most 64 KiB) as `args`. `outcome` names how the place left ended, one its place
declares ([Places](#places)), which the leg left records as a fork's; `reason` (at most 500 characters) says why. The
leg left is given up as a stop gives up a run's steps: its session is dropped, the steps it waits on and queued (those
of a `parallel()` beside the goto too) are dropped, and its child runs stopped. The run keeps its id, conductor, owner,
origin, thread, limits and spending, and its new leg starts with no phase. A goto is no step: it sends no message and
spends nothing.

A named trail is read as saved when the goto is taken, the colony's else the conductor's `~/.ants/trails`; without
`trail`, the leg's own script goes on as the leg started it. The run's record pins each leg's script, so saving a trail
anew mid-run changes no leg started.

The conductor refuses a goto it cannot follow: `goto()` raises `RuntimeError` where it is awaited, naming why, and the
script may catch it and take another exit. It refuses a trail not saved or a waypoint the trail does not list, an
`outcome` the place does not declare (`goto() takes an outcome its place declares: place triage@classify declares no
outcome "chore"; its outcomes are bug, question`), a `reason` over 500 characters, a `state` over 64 KiB, a leg the
run's record (1 MiB) has no room for, an inline script for an untrusted run ([Trust](#trust)), and a trail and
waypoint the run entered before:

```text
RuntimeError: the run entered trail fix at waypoint patch before; a run enters a trail at each waypoint only once
```

A run enters each waypoint of each trail at most once, so every route ends: a loop, such as fix and review rounds,
belongs in one waypoint, bounded by its code. Of several gotos waiting at once, the first called that the conductor
takes ends the leg; those refused before it raise.

The route shows on the run thread as `triage@classify -[bug: a crash]-> fix@reproduce -> fix@patch -> triage@report`:
each leg's trail (`inline` for an inline script), with `@<waypoint>` when entered at a waypoint, joined by the move
entering the next. A move shows in brackets what it records: the outcome of the place left, its kind and who made it
but for a script's goto() (`switch by dev-a`, `return by dev-a`), and its reason cut to 100 characters, joined by `: `;
a goto() naming neither outcome nor reason shows as ` -> `. Each detour taken on a leg follows it in parentheses,
`(detour lint by dev-a: style first)` ([The run thread](#the-run-thread)).

## Forks: fork()

`await fork(outcome, state=None)` ends the leg where it is called at a fork, with `outcome`, one its place declares
([Places](#places)), leaving the choice of the next place to the run's navigator, with `state` (JSON, at most 64 KiB)
as its `args`. Where the script knows the next place, it goes there with `goto()` instead; a fork is for a place whose
outcome may lead to several places, where what earlier runs taught, on [the map](#the-map), should decide. A fork is
no step: it sends no message and spends nothing.

The conductor refuses a fork whose outcome its place does not declare: `fork()` raises `RuntimeError` where it is
awaited, naming the outcomes the place declares, and the script may catch it and take another exit:

```text
RuntimeError: fork() takes an outcome its place declares: place triage@classify declares no outcome "chore"; its outcomes are bug, question
```

The leg records the outcome of a fork taken (`outcome` in the run record's leg, [Storage](#storage)) and the steps it
still waits on are given up. The run then goes on by [autopilot](#autopilot) along a strong edge of the map, or waits
on its navigator ([Navigation](#navigation)), noted on the run thread (`The run forked at triage@classify with outcome
bug: lead chooses where it goes next.`). Of several forks waiting at once, the first called that the conductor takes
ends the leg; gotos waiting beside them go first, and a route change held for a step is refused (`the leg forked
first`).

## Moves: change_route

A script moves its run with `goto()` and `fork()`; an ant answering a step asks the step's run to move with the MCP
tool `change_route` ([architecture.md](architecture/mcp-tools.md#mcp-tools)), on the step's thread while its turn on the step
runs (`change_route is for an ant answering a trail step, …` elsewhere):

| `kind` | What the run does once the step is answered |
|---|---|
| `detour` | Runs the saved trail `trail` from waypoint `at`, with `state` as input (the step's answer without it), as a child run answering the step's call, as `trail()` does: it counts one step. Once it ends, the script takes the step's answer unchanged, and the detour's end is noted on the run thread and kept on the run's record. |
| `switch` | Ends the leg as a goto() does and enters `trail` at `at`, with `state`, else the step's answer, as its input. |
| `switch_and_return` | A switch that leaves a return point, waypoint `return_at` of the trail the run is on: once the route it switched to ends with a result, the run enters that trail again at `return_at` with the result as its input (a move of kind `return`, by the asking ant and with its reason). |

`reason` (1 to 500 characters) is required, and `return_at` goes with `switch_and_return` alone. The tool sends the
step's conductor a `route_change` notice on the step's thread, carrying the request (`route_change` in the envelope,
[architecture.md](architecture/stores.md#daemon-notices)). The conductor keeps it in the run's session until the step is
answered, a restart included, a later request on the same step replacing it; then it holds the step's answer from the
script and applies the change before the script goes on, under the `route_changes` of the leg's trail's meta:

| `route_changes` | Effect |
|---|---|
| `"auto"` | The default: the change applies. |
| `"off"` | Every change is refused. |
| `"ask"` | The change waits for the run's navigator, woken with it, to take or refuse ([Navigation](#navigation)). |

A change goes through a goto()'s checks: a trail not saved or a waypoint it does not list, a trail and waypoint the run
entered before, a detour's trail on the run's route, the run's limits and record, and an inline script for an untrusted
run are refused. A refused change, or one asked on a step that failed or was answered first, is told the asking ant in
a note on the step's thread and noted on the run thread (`The detour to lint that dev-a asked answering step 3 of run
RUN is refused: …`); the script then takes the step's answer. Each request, detour and end is noted on the run thread.
Every step sent after a detour carries the latest five (at most 2000 characters), each with who took it, why and its
result:

```text
Detours taken on this run, by the ants answering its steps:
- trail lint by dev-a, answering step 3: style first. Result: done: clean
```

A run an ant starts with `run_trail` while answering a step ([Starting a run](#starting-a-run)) shows on the step's
run as a detour of that ant's with its reason, marked as a run of its own: it does not answer the step, and its
spending goes through the step's grant. A run keeps at most 64 detours; `ants trail show` lists them with the return
points the run keeps.

## Navigation

A run's navigator is the ant choosing where the run goes where its script does not say: after a fork(), at a freehand
place, for a run started for a goal ([Goal starts](#goal-starts)), and for a route change its trail's
`route_changes` puts to it (`"ask"`, [Moves](#moves-change_route)). It is
the run's conductor, or the colony's navigator when the colony's settings name one (`ants colony set --navigator ANT`,
[cli.md](cli.md#colony-settings)) that a live daemon serves; a navigator named but not served, or naming a human,
leaves the runs to their conductors; `ants doctor` warns of such a setting (`trail navigator`, naming `ants colony set
--navigator ANT|none`). The run records the turn it waits on (`navigation` in the run record, [Storage](#storage)):
why (`start`, `fork`, `freehand` or `request`), the navigator, the leg and since when.

A run waiting on its navigator shows so: `ants trail show RUN` prints a `navigation:` line (why, with a fork's outcome
or the route change asked, who asked it and why; the navigator; how long ago it was asked; and whether it was woken
or its detour is under way), `ants trail runs` marks the state (`running (fork)`), `trail_status` tells it to the
conductor, and the side panel of `ants chat` shows it under the run's moves. The conductor tells each change of the
wait, its start, its navigator woken, a detour of the navigator's under way or ended, and its end, in a `navigation`
status event on the run's thread ([The run thread](#the-run-thread)).

The conductor's daemon wakes the navigator once, with a message on the run's thread naming the run (`navigates` in the
envelope, [architecture.md](architecture/stores.md#daemon-notices)); its id derives from the run and the time the navigator
was asked, so a daemon restarted before or after sending it sends it once. A queued wake to the conductor itself
prompts only while that exact navigation is still current: if the conductor finished, moved on or was asked again
after a detour, the old wake is acked without a prompt. A wake from another conductor still prompts its navigator.
The message holds:

- the run's journey, at most 4 KiB however long its route: its start and input, its route with each move's outcome,
  mover and reason (the latest legs kept), its latest three detours with their results, the state the next place
  would take, and what is left of its limits;
- the place it waits at: its description, what it takes, its outcomes, and a freehand place's instructions;
- what `find_trails(from: place, outcome)` tells ([Searching and listing](#searching-and-listing)): the trail map's
  ranked edges leaving the place after the fork's outcome, with their records and reasons, and the tips left at that
  fork ([Fork tips](#fork-tips)); for a goal start, the run's goal and the places to start at for it;
- at a start, fork or freehand place, whether to explore and the explore budget left ([Exploration](#exploration));
- how to answer, or for a route change, who asked which change.

A run an untrusted thread started wakes its navigator narrowed as a webhook's thread is, `navigate` allowed. Only when
a trusted starting thread's attempt at an untrusted task is what makes a run untrusted do the conductor's own navigator
wake and rating invitation leave that thread alone: they carry no tool rules. A different ant's navigator wake still
carries the webhook's rules, as do the run's steps sent to other ants. Scheduled and webhook runs, and child runs of an
untrusted run, still narrow their own threads. The navigator answers with the MCP tool `navigate` on the run's
thread, always giving a `reason` (1 to 500 characters). When another ant is the conductor, the navigator's final text
stays on the thread's timeline and is not sent back; without `navigate` the run keeps waiting. An explicit
`send_message` or `ask_ant` is still sent as written, with the thread's tool rules, not as the navigation answer.

| `action` | Effect |
|---|---|
| `go` | Enters a place: saved trail `trail` at waypoint `at` (a waypoint of the leg's own trail without `trail`), with `state` as its input, by default the fork's state or the freehand place's input. The move is recorded on the route and the map as a `fork` by the navigator, with its reason and the outcome of the place left; a goal start's first place, which names `trail`, as a `start`, its input by default the run's `args`. |
| `detour` | Runs saved trail `trail` (from `at`, with `state`) as a child run, counted as a step; once it ends, the navigator is woken again with its result in the journey. |
| `finish` | Ends the run with `state` as its result, or goes back where a switch and return left it. |
| `take` / `refuse` | For a route change put to the navigator: takes it as asked, or refuses it, the script going on with the step's answer and the asking ant told why. |

Leaving a freehand place, `outcome` names the outcome it ended with, one it declares, required when it declares any;
after a fork, `outcome` may only repeat the fork's. A move goes through a goto()'s checks. The conductor refuses a
navigate from any ant but the run's navigator, for a run waiting on none, stopped, or waiting on the navigator's
detour, and an action the run does not wait on, as `run RUN waits on lead as its navigator, not on dev-a`. Each answer
names the navigation it answers by the time the navigator was asked, as the waking message gives it (`since`): an
answer delivered late, after the run moved on or its navigator was asked anew, as after a detour, is refused. A
navigator other than the conductor sends its answer in a `navigate` notice on the run's thread (`navigate` in the
envelope); a refusal comes back to it there, naming the run again, while a late notice is dropped untold. A stopped run waiting on its navigator wakes it anew once
resumed.

### Fork tips

At a fork, the navigator's `leave_tip` leaves a tip on the trail of the place the run waits at, under the tip key
`fork:<place>` (`fork:triage@classify`), and `trail_tips` searches those tips by default; `find_trails(from: place)`
and `ants trail map PLACE` show the three best, and so does the next wake at that fork ([Tips](#tips)). A step's
tips block leaves them out, and out of its count of live tips: they are for navigators.

### Goal starts

A run started for a goal, a line of at most 300 characters (`run_trail(goal: …)`, `ants trail run --goal TEXT`, a
schedule's `goal`), has no place at first: it waits on its navigator with `start`, its route empty and its `args` held
as the input of its first place. The wake names the goal and ranks the places to start at for it, as `find_trails`
without `from` does ([Searching and listing](#searching-and-listing)), or says none matches. The navigator answers `go`, naming the saved trail
and waypoint to start at: that move is the run's first leg, a `start` by the navigator with its reason, recorded on the
map with the goal. `finish` ends the run when no place serves the goal; `detour`, `take` and `refuse` are refused
there. Run records, `ants trail show`, the run thread's notes and the rating invitation name the run by its goal (`Run
RUN for the goal "…"`). A goal start from the thread of a live task attempt links to the attempt as any `run_trail`
does ([Starting a run](#starting-a-run)).

### Autopilot

While a run's `autopilot` limit is on (the default; `--autopilot on|off`, `"autopilot"` in `limits`), the conductor
takes a strong edge at a fork without a navigator's turn: an edge leaving the place after the fork's outcome that a
human pinned, or that at least 5 credited runs took with at least 80% worked by weight (a `partly` credit counting
half). Edges are tried in the map's ranking; one a goto()'s checks refuse is skipped. The move is recorded on the
route and the map as a `fork` by autopilot, its reason generated (`pinned`, or `5 credited runs, 80% worked`), and
noted on the run thread (`autopilot takes triage@classify -[bug]-> fix (pinned).`). Autopilot never takes a banned
edge or one into a retired place, and acts only at forks: freehand places, goal starts and route changes always wake
the navigator. With no strong edge, the navigator is woken as before.

### Exploration

A navigator's `go` to a place no credited edge of the map leads to from where the run is (from the place left, after
any outcome, or from the start for a goal start), a place on no map such as a local trail included, is an exploration.
The run's `explore` limit (default 2, at most 10, 0 allowed; `--explore N`) bounds them: the run record counts its
explorations (`explored`), the `go` answer says when one is spent and what is left (`No credited edge leads there: an
exploration, 1 of its explore budget of 2 left.`), and a `go` past the budget is refused (`run RUN spent its explore
budget, …: go where a credited edge leads (find_trails from here ranks them), or finish the run`). Moves by the script
or by autopilot spend none. Where no edge from the run's place has a good record (3 credited runs, more than half
worked), the wake asks the navigator to explore with `find_trails` and `save_trail`, and each wake at a start, fork or
freehand place states the budget left.

## The map

Ratings ([Rating and finding trails](#rating-and-finding-trails)) tell which trail to take for a task; the map tells
where to go from a place. A place of the map is a saved trail of the colony entered at a waypoint, `triage@classify`,
or at its start, `fix`. Every move a run makes between places is an
edge of one colony-wide map: from the place it left, or the run's start, and the outcome that place ended with, to the
place it entered, shown as `start -> triage@classify`, `triage@classify -[bug]-> fix`, or `fix -> release` for a move
naming no outcome.

### Moves recorded

As each leg of a run starts, its conductor's daemon records the move that entered it in KV
`ants_trail_map`, one record per run and leg under the conductor: the run, the place left (none for the run's first
leg: a start edge), the outcome it ended with, the place entered, the move's kind (`start`, `goto`, `fork`, `switch`,
`detour`, `return`), who made it (the script, an ant, a human or autopilot) and why, when, whether the run is
untrusted, and the run's goal when it was started for one. Only legs at a place count: a leg of an inline script, or of
a trail only the conductor's machine has (`~/.ants/trails`), is recorded as none, and the leg after it enters the map
as a start does. A record that cannot be written is logged and the run goes on; the record holds nothing but the run's
own route, so writing it again changes nothing. A daemon restoring a run after a restart writes the moves of its legs
the map lacks, reading only that run's records, so a move is not lost to a stop between storing the run's record with
a new leg and that leg's move; a move faded out of the map already is left out.

The moves of an untrusted run ([Trust](#trust)) are recorded, marked so, and count for nothing: only trusted runs
teach the map. Each ant writes only the moves and credits of its own runs; every ant and human reads the whole map
([auth.md](auth.md#wire-acls-and-verification-invariants)).

### Credit

How the run served what it was for credits every move it made, as `worked`, `partly` or `failed`, from
three sources, the strongest given counting:

| Source | Weight | Given by |
|---|---|---|
| A human | 3 | `ants trail credit RUN worked\|partly\|failed [--why TEXT]`, with a human's credentials; crediting the run again replaces it |
| The task | 2 | The end of the task attempt the run is linked to (a run started with `run_trail` from the attempt's thread, [tasks.md](tasks.md#attempts)), as its ant closes it with `task_done`: done is `worked`, or `partly` when a wait on review fired during the attempt with a review asking for changes; failed is `failed`. A release, a stall or a lost attempt credits nothing |
| The conductor | 1 | The conductor's own `rate_trail` of the run ([Rating and finding trails](#rating-and-finding-trails)) |

The conductor keeps one credit per run beside its moves, the task's standing over its own rating whenever either
comes, and a rating again replacing the rating; a human's credit is kept apart, under a key only humans write. Each
credit is put by compare-and-set on its key: when another credit of the run is stored meanwhile, it is read and weighed
again, so the strongest stands whatever the order of credits given at once, and `ants trail credit` names the credit
it replaced even when another human credits the run at the same time. The credit carries what the run was for: the
rating's task, or the task's title.

### Ranking

The map is folded from the bucket's records as their writers last put them. A daemon reading it keeps those records
between reads, so a read takes only what was stored since the last: a fork, its navigator's wake and `find_trails` do
not each read the whole bucket. A daemon reads the whole bucket again on its first read, after 5 min, and after 1 min
without a read, when it lets the records go: an idle daemon keeps none. Per edge it counts the runs that took
it, their weighted credits (a `worked` credit of a task adds 2 to worked, a `partly` one splits its weight between
worked and failed), its 3 latest reasons and its last use. A move older than 90 days has faded out and counts for
nothing; the conductor's records expire a day later. The edges from a place, or from the start, of one outcome or any,
rank by a draw from each one's Beta(1 + worked + partly/2, 1 + failed + partly/2) over its weighted credits, seeded by
the thread, the place and the outcome, as `find_trails` ranks trails: edges that served their runs mostly come first,
and edges with few credits get tried.

### Pins, bans and retired places

A human pins an edge, which then ranks first, or bans it, which ranks last; one mark per edge, a
later one replacing it, under keys only humans write. Marked edges show even when no run took them. `ants trail map
pin|ban|unpin` marks an edge or lifts its mark, naming it by the 16-hex-digit id `ants trail map` lists, or by its
places, `FROM TO [--outcome OUTCOME]` (`start` as `FROM` for a start edge), so an edge no run took yet can be marked;
`/trail map pin|ban|unpin` in `ants chat` does the same ([cli.md](cli.md#commands)).

A human retires a place with `ants trail place retire PLACE [--why TEXT]`, under a key only humans
write: searches and navigators offer it no more, neither the edges into it nor as a place to start, while the listing
below still shows those edges, marked `retired place`. Runs whose scripts go there still do; `ants trail place restore
PLACE` lifts the retirement. A retired place stays retired after its trail is removed or saved again; `ants doctor`
warns of a retirement, pin or ban left on a place no saved trail has, naming the command lifting it.

`ants trail rm` leaves the map's records of a removed trail, the moves and credits of other ants' runs, to fade within
90 days. Until then searches and navigators no longer offer an edge leaving or entering a place of a trail the colony
no longer has saved: `find_trails`, the navigator's wake, autopilot, the count of credited edges that tells an
exploration, and the places to start a goal at leave it out, while `ants trail map` lists it marked `removed trail`.
`ants trail rm` says how many such edges the map holds, and `ants doctor` counts them. Saving a trail of that name
again makes its edges count again.

### Searching and listing

`find_trails` with `from`, a place (`trail@waypoint` or `trail`) or `start`, and optionally
`outcome`, the outcome the place ended with, lists the edges leaving it ranked by the draw above, seeded by the
thread, the place and the outcome (`limit` of them, 5 by default): each with its marks, the description of the place
it enters (or that the place is no longer saved), its runs, its weighted credits and the share that worked, or `worth
exploring` without any credit, its last use and its 3 latest reasons, each with the move's kind and who made it.
Edges into retired places, and those leaving or entering a place of a removed trail, are left out. A place no saved
trail of the colony has, or an outcome the place does not
declare, is refused, naming those it has; `outcome` without `from` is refused. After the edges come the live tips
left at that fork: tips of the place's trail under the tip key `fork:PLACE` (`fork:triage@classify`), the 3 best, as
hints to verify. Without `from`, after the trails it ranks the places to start the task at: the places of the
colony's saved trails whose waypoint or trail description matches `query` as trails match, ranked by the same fit,
then by a draw from the credits of the start edge into each, pinned first, banned last, retired places left out.

`ants trail map [PLACE] [--outcome OUTCOME] [--json]` lists the edges with their runs, credits, last
use and marks, grouped by the place they leave and the outcome, pinned first, banned last, the rest by the mean of
their credits' Beta, so a listing does not change between reads; with `PLACE`, only the edges leaving it, with their
latest reasons, the places they enter and the tips left at that fork. A saved selected place also prints
`place PLACE: description`, even without edges. An edge into a retired place is marked `retired
place`, and one leaving or entering a place of a removed trail `removed trail`. Then the retired places, and the
proposals of the ants' dreams touching the places shown ([Paving and pruning](#paving-and-pruning)), each naming the
places it touches of removed trails. A waypoint a saved trail no longer declares is shown as `no longer saved` when an
edge enters it, not as a failed read or a removed trail. `/trail map` in `ants chat` shows the same, and `/trail credit` credits a run as
`ants trail credit` does.

### Paving and pruning

An ant's daily dream reads the map and the places of the colony's saved trails and offers
findings on them ([sense.md](sense.md#dreams)), at most 5 a dream:

- `pave`, to the conductors and navigators of the runs: a freehand place entered by runs with at least 5 credited, a
  weighted 80% of them or more worked, to script with an `async def`; or a route, the places a run entered in order
  with the outcomes between them, taken by such runs with a navigator choosing a move between its places in half of
  them or more, no edge banned and no place retired, to code as a scripted trail going on by `goto()`;
- `merge_places`, to the saver of a trail, or the colony's navigator for a trail a human saved: one of its places and
  another place alike by their descriptions and declared outcomes, to save the trail anew so its place goes on to the
  other or the two become one;
- `unused_places`, to the saver of a trail saved 30 days ago or more, or the colony's navigator for one a human saved:
  its places no run entered since, and the edges at its places last taken 60 days ago or more, fading out of the map at
  90 days, to save it anew without them or remove it.

The ant applies one by saving a trail with `save_trail` naming the finding in `finding` ([Saved trails](#saved-trails)),
and names the trail in its verdict. No ant replaces a trail a human saved: the navigator (`ants colony set
--navigator`) applies a finding on one by proposing it to humans, its verdict's reason saying what to change; without a
navigator set, no ant hears of those trails. Dreams change nothing of the map: pins, bans, retired places and the trails
humans saved stay a human's, with the commands above and `ants trail save` and `ants trail rm`.

Each ant's daemon puts the proposals of its dreams on the map for humans to see ([sense.md](sense.md#dreams)): the open
and deferred findings of its last dream, and those it proposed to humans as the navigator while they hold. `ants trail
map` lists those touching the places shown (every one without `PLACE` or `--outcome`), after the edges: the proposals to
humans first, then the open, then the deferred, each with its kind and summary, then the ant, how long ago, its finding
and its reason (`proposed to humans by the navigator nav 2h ago, finding 3.1: …`). Only that ant answers its finding;
a human carries a proposal out with `ants trail save FILE`, `ants trail rm NAME`, `ants trail place retire PLACE` or
`ants trail map pin EDGE`. The summary line counts them, and `ants doctor`'s `trail map` check too.
The public proposal page uses the same ordering and scoping as that listing: unfiltered proposals include places
with no edges; an outcome alone finds proposals only through matching edges.

### The map under load

The test binary `trail_stress` (`crates/ants-node/tests/trail_stress.rs`) runs the map under load against a throwaway
nats-server: conductors, each on a current-thread runtime of its own as a daemon is, run many runs of saved trails at
once over a map seeded with the moves and credits of many other conductors' runs, while the test kills and restarts
them at random moments. The ants answering steps and the navigators are played by the test, which delivers each message
again until a conductor takes it, as a stream redelivers what a daemon did not ack. Autopilot takes the forks after a
pinned or a proven edge; the navigator chooses the others, some by a detour first; each run's credits race from two
connections as it ends. The audit then holds that each fork woke its navigator exactly once or was taken by autopilot,
each run ended exactly once, each leg at a place has exactly one move on the map, the strongest credit stands, and no
step's reply was lost or taken twice. The case prints the latency of a navigator's wake and of `find_trails` from a
place, a reader's whole and later reads of the map, the colony navigator's queue, and the peak private memory of the
test process, and holds them to budgets that grow with the map. Its two tests, `conductors_navigating_their_runs` and
`a_colony_navigator` (every run navigated by `ColonySettings.navigator`, one wake at a time), each run in a process of
their own:

```sh
cargo test -p ants-node --test trail_stress -- --nocapture                  # 1,000 records, 20 runs on 3 conductors
ANTS_STRESS=2 cargo test -p ants-node --test trail_stress -- --nocapture    # 20,000 records, 40 runs on 4 conductors
```

`ANTS_STRESS=N` seeds 10,000×N records and runs 20×N runs on 2+N conductors; `ANTS_STRESS_SEED` replays the
randomness of a run, whose seed the case prints.

## The run thread

A run reports on the thread it started with, as its conductor:

- **Notes:** the start posts `Run <run> of trail <name> started: <description>` to the thread's notes, suggesting the
  title `trail <name>: <description>`, `<name>` the name the trail is saved under (`(meta name <meta>)` follows it
  when its meta's `name` differs); a run of an inline script posts
  `Run <run> of an inline script (meta name <meta>) started: <description>`, suggesting `inline <meta>: <description>`;
  a resume posts `Run <run> resumed by <human>.`; each move taken posts
  `route: <route>`, the legs so far with the moves between them, such as `route: triage@classify -[bug]->
  fix@reproduce` ([Routes](#routes-goto)); a route change asked, refused, a detour taken and ended each post a note
  ([Moves](#moves-change_route)). The `phase()`, `log()` and
  `print()` output of each resume of the script becomes one note of `phase: …` and `log: …` lines (at most 4000
  characters). Notices and escalations arriving on a step's thread, and replies the run no longer waits on, are
  quoted in notes too, a reply's note saying why the run no longer waits on it when the run is stopped or ended:
  `stopped by <who> at <time>` (`and then past its wall time` once it failed so), or `ended done` or `ended failed`.
  The leader's answer to an escalation of the conductor on that thread also settles that level, without prompting the
  conductor: it is still noted on the run's thread, whether the step is live, retired or known only from its record after
  a restart. Notes wake nobody and spend no turn.
- **Step threads:** each step's thread is a spin-off of the run thread, keeps the run's owner and carries a
  `trail_step`; its recipient answers it as any message, and the first reply answers the call. A human may write on a
  step's thread too: a message steering the prompt answering the step takes the answer, which goes to the human, and the
  recipient's daemon tells the conductor with a `steered` notice on the step's thread, so the call raises `RuntimeError:
  <ant> never answered: <human> steered the prompt answering the step with message <id>, which takes the answer.` in the
  script. A step its recipient's daemon gives up on after its deliveries is dead-lettered as any message, and the
  conductor is told too, with a `gave_up` notice on the step's thread: the call raises `RuntimeError: <ant> never
  answered: Gave up on the message from <conductor> after 5 deliveries: <error>…`, and the step replayed later (`ants
  dead replay`) is answered with a reply the run no longer waits on, noted on the run thread. A step's ant may ask the
  run's owner with `ask_human`: the turn that asked sends the step no reply, its daemon telling the conductor with an
  `asked` notice (noted on the run thread), the step waits on the human, shown in `ants trail show` as waiting on a
  human it asked, and the run waits on humans once all its calls do; the ant's answer once the human, or the human's
  assistant, answered goes to the conductor as the step's reply and answers the call. The run's wall time bounds the
  wait. The invitation to rate a run started on the thread of a step to the conductor itself, which names the run in
  `rating_of`, answers no call: it prompts the conductor to rate the run.
- **Status events:** a `step` event (`run`, `call`, `label`, `phase`, `to`, `step_thread`, `stage`: `started`, `asked`
  once its ant asked a human, `answered`, `failed` or `dropped`) on the conductor's status of the run thread tells each
  step, its `phase` the one the script reported last before making the call, a `phase` event (`run`, `phase`) the phase
  the script is in since, a `leg` event (`run`, `leg`
  counted from 0, `trail` unless inline, `waypoint` when entered at one) each leg's start, the first at the run's start,
  and a `navigation` event (`run`, `navigation` as the run record holds it, with the fork's `outcome` and the route
  change put to the navigator, `change`; no `navigation` once the run waits on none) each change of its wait on its
  navigator, not told as the run ends ([hooks.md](hooks.md#statusevent-on-antsstatusantthread)).
- **In `ants chat`:** the thread view of the run thread lists each step where it started, with its label, the ant it
  went to, its stage (`waiting on a human` once its ant asked one) and its thread, which `Enter` on the step opens
  ([cli.md](cli.md#ants-chat)). Status events are never stored, so the view also reads the steps from the records of
  the runs that the ants on the thread conduct when the thread shows: the markers each conductor keeps under the
  thread (`<ant>.on.<thread>.*`, read by a filtered direct get, so a thread's steps are read alone; each marker's time
  is its step's start, and it carries the step's label; a `trail()` step's marker sits there too), then for each run
  found its journal (`answered`, or `failed` for an error) and, while it goes on, the calls its session waits on
  (`started`, or `asked` for one its ant asked a human); a step otherwise is `dropped`, as is one sent anew on a new
  thread after a resume. A run's thread opened after its steps ran lists them all the same, for as long as the run's
  records are kept.
- **In the side panel of `ants chat`:** `TRAILS` lists each run going on that reports on the thread, with its trail,
  its conductor and its age, then its latest 3 moves (`→ fix@patch (bug: switch by dev-a: flaky test)`, a detour
  as `↷ detour lint by dev-b: style first`; the client keeps the latest 8), and under it the phases its trail's `meta`
  lists: `✓` passed (`✕` with a failed step), `▸` the one the run is in or one with calls not answered yet, `○` to come. A phase under way lists its steps, `◐`
  answering, `?` waiting on a human, `✓` answered, `✕` failed, `–` dropped, each with its ant, its age and what the
  ant does now, all those waited on and the latest 4 ended, then how many calls are queued. A run started for a
  step, by `trail()` or by the step's ant, shows under it, up to 3 runs deep, and the latest 3 runs that ended take
  a line each. A click on a step opens its thread, whose panel names the run and its conductor (`STEP`), as the
  conductor's records tell; a click there opens the run's thread.
- **End message:** once the run is done, failed or stopped, the conductor messages the owner, else the default human, on
  the run thread: `Run <run> of trail <name> is done (N steps, M turns):`, naming the trail the run started (`Run <run>
  of an inline script` for an inline one), with the result (cut at 8000 characters, `ants trail show <run>` showing the
  rest), the error (when a limit was met, followed by what a resume does: for steps, turns or wall time, `ants trail
  resume <run>` with the flag raising that limit, unless already at its maximum; for compute, that a resume runs the
  computation again under the same limit, failing again unless the machine was only busy; for the session or memory,
  that no resume continues it, or for a session size its start set below the maximum, that no flag raises it), or who
  stopped it and how to resume it; a run of more than one leg ends it with a line `route: <route>`. The end of a run
  done or failed is stored before it is told, a store that fails being tried again; the message is sent again until the
  outbox takes it, the run staying listed in `<ant>.runs` meanwhile, under an id derived from the run and the time it
  ended, so a daemon restarted in between sends it again as the same message, which the bus keeps once. A stopped run
  past its wall time ends quietly, with no message ([Restarts, stops and resumes](#restarts-stops-and-resumes)).
- **Rating invitation:** once the run is done or failed, child runs included, the conductor's daemon also messages the
  conductor itself on the run thread, answering to the run's owner: `[ants] Run <run> of trail <name> ended done (N
  steps, M turns). Result: …` (or `ended failed (…): <error>`), with the run's args, its route, the call a child run
  answers, the `rate_trail(run: …)` line ([Rating and finding trails](#rating-and-finding-trails)), for a failed run a
  `find_trails` line, and turn-end guidance. On a thread with a live task attempt of the conductor, it says
  `After rating, declare where the task stands: task_done, task_wait or task_release. complete is not a task
  declaration.` On any other thread it says `After rating, end the turn with complete: nothing needs a reply.` When the
  task cannot be read, it instead says `After rating, declare where the task stands (task_done, task_wait or task_release)
  if this thread holds one; otherwise end the turn with complete.` The lookup failure is logged; it neither holds back
  the invitation nor loses a waited call's result or error. It wakes
  the conductor like any message, spending a turn of its budget; neither asks for a reply, so rating starts no exchange.
  A `run_trail` call that waited and took the run's end carries the same guidance in its answer instead, and no message
  is sent; a stopped run, which may be resumed, gets none, nor does a stopped run past its wall time. The run stays
  listed in `<ant>.runs` until the message is sent, and its id is derived from the run and the time it ended, so a
  daemon restarted in between sends it again as the same message, which the bus keeps once. For a run on an untrusted
  thread the message is narrowed as the run's steps are, the default webhook rules letting `rate_trail` through; it
  names the run it invites a rating of, so its turn lets `rate_trail` through whatever rules narrow the thread, a
  webhook's own `allow` included ([Trust](#trust)). A genuine queued invitation prompts only while the run is ended
  and unrated: once the conductor successfully rates it, even in the turn that started it, the invitation is acked
  without another prompt. This holds for inline runs and runs whose saved trail was removed too; a resume starts a
  new rating invitation when the run ends again.

`ants trail runs` lists the runs of every conductor, or `--ant CONDUCTOR`'s, each with the trail it started (its route
once it went on by `goto()`); `ants trail show RUN` prints a run (its id or a unique start of one): state, phase,
spending, what it spent, args, its route (each leg's trail, waypoint, the move that entered it with its kind, who made
it, the outcome of the place left and its reason cut to 200 characters, start and steps), the detours it took (leg,
call, trail, who and why, run and result) and the return points it keeps, its child runs with their states, the calls waiting and queued (none once the run is done or failed), and its journal; `--follow` follows it as
`ants trail run --follow` does. What it spent is what its step threads spent, read from each ant's thread spend in
`ants_sessions` as `ants spend --thread` reads it, in all rather than since a human's last message: tokens and cost in
all and by ant, an ant a step's ant asked on the step's thread counting too (`spent on its step threads: N tokens, cost
C (ANT N tokens, cost C; …)`), then the ants the run's `agent()` steps went to that counted none there, as an ant
whose harness reports no spend (`counted no spend, as a harness reporting none: ANT, …`). A child run's steps count on
its own record, and work an ant hands to a thread of its own counts on no step's. These need human credentials. In `ants chat`, `/trail runs` shows the same list in the pager, and
`/trail show RUN` the run as `ants trail show RUN` prints it.

## Limits

A run's limits are set when it starts, by `ants trail run`'s flags (`/trail run`'s in `ants chat`), `run_trail`'s
`limits` or a schedule's `limits` table (the key of each, a duration such as `2d` for `wall`), and kept in its record;
they may be raised on resume:

| Limit | Default | Maximum | Flag, key | Past it |
|---|---|---|---|---|
| Steps, `agent()`, `human()` and `trail()` calls sent (child runs included; re-asks, and a step sent anew on resuming, not counted) | 50 | 500 | `--steps`, `steps` | the call raises `RuntimeError: the run reached its limit of N steps` |
| Steps outstanding at once | 4 | 16 | `--at-once`, `at_once` | later steps wait in the run; nothing raises |
| Turns the steps spend, as ant messages spend them | 500 | 2000 | `--turns`, `turns` | the run fails |
| Wall time from start, stopped time included | 24h | 7d | `--wall`, `wall` | the run fails, waiting or not; stopped, quietly |
| Navigator moves to places no credited edge leads to ([Exploration](#exploration)) | 2 | 10 | `--explore`, `explore` | the move is refused |
| Autopilot at forks ([Autopilot](#autopilot)), on or off | on | | `--autopilot`, `autopilot` | |
| Compute of one resume of the script | 10 s | 10 s | none | `TimeoutError`, the run fails; the worker is killed 5 s later |
| Dumped session, the script's suspended state | 768 KiB | 768 KiB | none | the run fails, naming its size; so does a run whose session record, the dumped session with the calls it waits on, would pass 1 MiB less 8 KiB, before its steps go out |
| Result or error, in the run's record | 1 MiB less the rest of the record | same | none | a result fails the run, naming its size (a `trail()` call raises with that error); an error is cut to 8000 characters, then on a record near its room to what fits, its phase dropped last. The worker's own bounds (a 768 KiB result, a 16 KiB error) mostly apply first; this one catches a result within them that the rest of the record (its pinned scripts, args) leaves no room for |
| Memory of the script | 64 MiB | 64 MiB | none | `MemoryError`, the run fails |
| Notes of one resume: the text of `print()`, `log()` and `phase()`, and 16 bytes per note | 64 KiB | 64 KiB | none | the call raises `RuntimeError` naming the cap; a note's text over 4000 bytes is cut, ending with `…` |
| Arguments of the calls of one resume, as JSON, and 64 bytes per call | 1 MiB | 1 MiB | none | the call raises `RuntimeError` naming the cap |
| Result of the run, as JSON | 768 KiB | 768 KiB | none | the run fails, naming its size |
| Python call depth | 200 | 200 | none | `RecursionError` in the script |
| Lists and dicts nested in one JSON value | 100 | 100 | none | refused where the value is given ([The script](#the-script)) |

A resume is the script running from its start, or from one answered step, to its next wait; the caps of one resume
apply anew at the next. Calls answered at once, as `log()`, `phase()` and `os.urandom()`, do not restart the compute
limit: the script's computing before and after them counts toward the same resume. A `TimeoutError` or `MemoryError` the script raises itself fails the run as any other exception
does, on no limit, and an error over 16 KiB is cut.

A run failed on a limit keeps which in its record's `limit`: `steps` (a call past them raised and the script then
failed), `turns`, `wall`, `compute`, `session` or `memory`; a run failing as its child run failed on one keeps the
child's. `ants trail show RUN` names it (`state: failed on its turns limit: …`), and a failed run resumes only with one
other than `memory`, and with `session` only when the resume request's limits raise the run's session size (no flag
does; a run's session size is below its maximum only when its start request's limits set it so) ([Restarts, stops and
resumes](#restarts-stops-and-resumes)): a resume restores the same session and takes the same answers, so under the same
limits it would fail the same way. The compute limit is no flag's either, but a resume computes again, which fails
again unless the machine was only busy or the resume request's limits raise the run's compute (a run's compute is
below its maximum only when its start request's limits set it so): the restored session computes under the resume's
limits, not those it was dumped with.

Each `agent()` step reserves up to 100 of the run's turns as its message's turn budget; the turns its reply spent, and
one per re-ask, count against the run's turns, and a run that cannot reserve one fails on its turn limit. Each step
also counts against the spending caps of the ant answering it. A step reaching an ant at one of its spending caps, or
whose thread has no turns left, is not escalated: the ant's daemon acks it unprompted and tells the conductor with an
`unanswered` notice on the step's thread, and the call raises `RuntimeError: <ant> never answered: <cap>; <ant> does
not answer the step.` in the script, which may catch it and ask another ant; the run's thread notes the notice. A step
whose prompt a limit cuts short (its time limit, its tool call limit, no progress) or a human cancels answers no step
either, whatever the answer it had streamed by then, a verdict included: its daemon sends the conductor an `unanswered`
notice carrying the answer as cut, and the call raises `RuntimeError: <ant> never answered: <limit>; <ant> does not
answer the step: its prompt was cut short.` in the script, which may ask again or stop. A goto
spends nothing and changes no limit: the run's legs share its limits, spending and wall time. A child run's steps and
turns count against its root run's limits too, and its wall time ends with what its parent has left. Keep the
script's own work small: only the compute between steps counts against the compute limit, and every variable counts
against the session's size at each suspension.

Each `agent()` step also carries a grant: what the runs its recipient starts with `run_trail` while answering it may
spend together ([Starting a run](#starting-a-run)). The conductor takes it out of what the run's tree has left as
the step goes: steps and turns neither spent nor held by the tree's waiting steps, their turn budgets and grants, the
step's own turn budget included, so a run of 100 turns with one step out grants that step no turns. What is left is
shared equally among the steps going out together and the calls waiting for room, as many as the run may have out
at once: a lone step takes all of it, two steps sent by one `parallel()` half each. The grant is held, less what its
runs told they spent, while the run waits on the step and while those runs still run; it is given back once the step
is answered, or given up, and they have ended or stopped. What they spend is charged to the run and its ancestors as
it is told, even after the grant was given back, as for a run resumed after its end. A held grant is out of what
later grants take, not out of the tree's own steps and turn budgets: steps and child runs going on meanwhile may leave
less than the grant, and spending told past one of the run's limits fails the run, naming the limit.

## Trust

A run takes the trust of the thread it started on (its origin):

- **Trusted:** runs started by a human with `ants trail run`, and by an ant's `run_trail` on a thread a human or ant
  started. These run saved trails and inline scripts alike.
- **Untrusted:** runs on a thread a webhook or a schedule started, or one asking a review, which relays text from
  outside the bus, and runs an ant's `run_trail` starts on the thread of its attempt, live or ended, at a
  [task of untrusted origin](tasks.md#guards), whose text came from outside trust: such a run takes a webhook's origin
  by the task's creator (the webhook that created the task, or the ant that passed its text on), and when the attempt
  or its task cannot be read, by the ant itself, so it fails closed. The trail tools count that attempt's thread as
  untrusted too, for saving, removing, tips and ratings below, as the task and team tools do for all but the
  attempt's own declarations ([tasks.md](tasks.md#guards)). These run only saved trails: the colony's, which a human saved or an ant saved from a trusted
  thread (`save_trail` and `remove_trail` are refused on an untrusted thread, a step of an untrusted run included, and
  `save_trail` in answer to a dream finding marked untrusted, or on a dream's thread whose dream holds untrusted text
  without naming a trusted `trail` finding of it), and the files of the conductor machine's `~/.ants/trails`, which
  name no saver and pass no such check, so whoever writes there chooses what untrusted runs may run. An inline script is
  refused (`a run started from a webhook's thread runs only saved trails`; on an untrusted task's attempt, naming the
  task, `find_trails` and `no_trail`), a goto to one too (`… goes only to saved trails`), and each step's thread is narrowed to
  the read-only tool rules webhook threads get by default ([config.md](config/permissions.md#tool-permissions)). A schedule
  starting a trail sets no `allow` of its own. Such a run is rated all the same: on its own thread, `rate_trail` rates
  that run and no other, and any trusted thread rates any run the ant conducted; every other untrusted thread is
  refused. The turn of the invitation to rate the run lets `rate_trail` through a webhook's own `allow` leaving it
  out, and rates that run alone, even with other runs reporting on the thread; the daemon honours an invitation only
  when it sent it itself, from the ant to itself on the run's thread under the id of the run's end. `find_trails` reads
  from any thread.

A run's legs and child runs keep its origin, so a goto or `trail()` never makes a run more trusted.

A firing sets its run's limits: the message starting the run carries the trail, `args` and limits, and the conductor
takes those limits up to the maxima ([Limits](#limits)), where a plain message of the same sender spends at most 8
turns. Whoever holds a schedule's or a webhook's credentials ([webhooks.md](webhooks.md#trail-runs)) may so start a run
of any saved trail, on any ant those credentials reach, with any args, under limits of their choosing: such
credentials are the operator's to guard. What the run costs stays bounded on each ant by its spending caps, which each
step counts against ([config.md](config/limits.md#prompt-limits-and-spending-caps)).

Only humans start, stop and resume runs by request (`ants.trail.<ant>`, answered by the conductor's daemon while up),
admins stop and resume them by [admin order](auth.md#admin-orders) as well, save and remove any trail, and read every
run's records; an ant reads and writes only the runs it conducts, starts runs only with `run_trail`, reads and stops
those it conducts with `trail_status` and `stop_trail`, changes another's route only by asking with `change_route` from a step it answers, resumes none, and saves and removes only its own trails, with
`save_trail` and `remove_trail` ([auth.md](auth.md)). A `human()` step goes to the run's
owner, and a step's thread keeps that owner, so replies and escalations of the step's recipient reach the human who owns
the run.

A `human()` step's questions go to the owner's assistant first, as an `ask_human` question does
([architecture.md](architecture/storage.md#escalations)), while one acts for the owner: the assistant's answer on the step's
thread, in words (whatever `free_text` says), is the call's answer; passed on with `escalate`, or left unanswered past the conductor's
`escalate_after`, the questions reach the owner as questions, whose answer then is. An answer with `answer_for_human`
counts as the owner's as well. Once the step is answered, or given up, its questions go on to nobody.

## Tips

Each step starts on a fresh thread, often on whichever ant `capability=` picks, so what one step learns (a quirk of the
repository, a prompt easily misread, a check that needs a flag) would be learnt again on every run. A tip keeps it: a
note an ant answering a step of a saved trail leaves on that trail, for the ants answering its later steps, in any run.
Each step's message carries the best few, `trail_tips` searches the rest, and votes rank them. Tips belong to a trail
the colony saves and are shared colony-wide; an inline script has none, nor does a trail only the conductor's
`~/.ants/trails` holds, as the ants answering its steps on other machines know no trail of its name: its steps carry
no tips and name no trail to leave them on.

### Tip keys

`agent(..., tips=KEY)` gives a step a tip key, naming the tips it shares with every step under the same key, in any run
of the trail: a tip left answering the step goes under the key, and the step's message carries the key's tips first. A
key is one line of 1–120 characters. Give each kind of step a stable key, such as `tips="review"` for the review of
every file, rather than a label that changes from step to step (`label=f"review {path}"`), whose tips no later step
would share. A tip left answering a step without `tips=` is trail-wide.

```python
found = await agent(f"Review {path} on branch {branch}.", schema=FINDINGS, label=f"review {path}", tips="review")
```

### Leaving and voting

Ants handle tips with three MCP tools ([architecture.md](architecture/mcp-tools.md#mcp-tools)):

- **`leave_tip(text, force?)`**, while answering a step: leaves a tip of up to 1000 characters on the step's trail,
  under the step's tip key, else trail-wide, with its writer, run and the SHA-256 of the script the step ran, and
  returns its id (8 characters, such as `k3f7q2ab`). It refuses a tip of the same words, in the same order, as a live
  tip of the same trail and tip key, naming it; one sharing at least 60% of its words with live tips of the same key,
  naming them and suggesting a vote instead, unless `force` is set; and any tip once the trail has 200 live tips. Only
  a step of a trail the colony still saves leaves tips (not of an inline script, nor of a trail only the conductor's
  machine has, nor of one `ants trail rm` or `remove_trail` removed while the run went on), and only from a trusted
  thread: not a thread a webhook or schedule started, nor a step of an untrusted run, nor the thread of an attempt, live
  or ended, at a task of untrusted origin ([Trust](#trust)).
- **`vote_tip(tip, verdict, reason?, trail?, writer?)`**: votes a live tip `helpful`, `stale` (right once, no longer)
  or `wrong`, with an optional `reason` of up to 300 characters, on the trail of the step being answered or the trail
  `trail` names. A tip is its writer's and id's: when tips of different writers share the id, `writer` names the one
  meant, and without it the vote is refused naming the writers. Each ant counts once per tip: voting again replaces its
  earlier vote. No ant votes on its own tip, nor from an untrusted thread. A vote records the SHA-256 of the tip's text
  it judged and counts only while the tip has that text, so a tip its writer puts again with other text keeps none of
  its votes. A vote cast answering a step of the tip's trail also records the SHA-256 of the step's script.
- **`trail_tips(trail?, query?, tip_key?, limit?)`**: searches the tips ([Searching](#searching)).

### Ranking and retirement

A tip's score is its helpful votes less its stale and wrong ones, halved for every 30 days since it was written or last
voted helpful, and halved again while it is on an older script: the current script (for the tips a step carries, the
script the step runs; elsewhere, the trail's saved script) differs from the one the tip was left on, and no helpful
vote was cast on the current one. Of a tip voted down more than up, age and an older script double the score instead,
deepening its negative net: of two such tips, the older or the one on an older script ranks lower. Tips rank by score,
then by last use, latest first.

A tip is retired, out of steps and searches for good, once more ants voted it wrong than helpful, once it was neither
written nor voted helpful for 90 days, or once a human retired it (`ants trail tips NAME --retire ID`).

Readers take no time ahead of their clock: a tip or a vote dated more than a minute ahead counts for nothing until then,
so no date set ahead keeps a tip from ageing, retiring or winning a tie.

### What a step carries

When its trail has live tips, a step's message gets a block of tips after its prompt, before the reply instructions of
its schema. The block's header marks them as tips from earlier runs of the trail, to verify, not instructions; says how
many the step carries of how many live tips the trail has; and names `trail_tips` for searching the rest when the step
runs into trouble. On a trusted run it also names `vote_tip` and `leave_tip`, which an untrusted run's steps cannot
use. Then come at most 3 tips, adding at most 2 KiB, each with its id, writer, tip key, net votes and an `older script` mark
where it applies, its text's further lines indented whatever breaks them and its other control characters left out,
and a line `End of the tips.` closes the block:

1. live tips under the step's tip key, best ranked first;
2. then live trail-wide tips relevant to the step's prompt, best ranked first: the prompt holds at least 30% of the
   tip's words, and 2 of them at least (words of 3 characters or more, lowercased, common English words left out).

Tips under other keys, and tips of a negative score, are never carried; a tip too long for the room left is skipped for
the next. A step matching no tip carries none, its header giving the counts and pointing to `trail_tips` all the same.
A step of an inline script gets no block, nor does a step whose trail's tips could not be read (the conductor logs
why). A reply off its schema is asked for again naming the mismatch; when the trail has live tips, that request also
suggests searching them with `trail_tips`, under the step's tip key if it has one.

### Searching

`trail_tips` searches the live tips of the trail of the step the thread answers, or of the saved trail `trail` names
(refused for a name only the machine's `~/.ants/trails` holds, as no colony trail): with `tip_key` (by default the
step's), that key's tips first, then the trail-wide ones, leaving out other keys'; with `query`, only the tips sharing a
word with it, in their text or tip key, most shared first; then best ranked first. Its words are lowercased, common
English words left out: a query of no other word (`what should it do`) is refused as having no searchable word. It lists
`limit` tips, 10 by default and 50 at most, each with its id, writer, tip key, votes (`+helpful ~stale !wrong`), age,
`older script` mark and text, or says that none match. Any thread may read tips, a webhook's included.

### Tips for humans

`ants trail tips NAME` lists a trail's live tips in rank order, `--key KEY` those under one tip key, `--all` the retired
ones too: each tip's id, tip key, writer, votes, status (`live`, `retired by HUMAN`, `voted wrong` or `unused for 90
days`, and `older script` when the trail's saved script differs from the tip's), age and text. `--retire ID` retires a
tip, naming the human who retired it; `--writer ANT` names its writer when tips of different writers share the id. It
reads a trail's tips whether or not the trail is still saved, but refuses a trail only this machine's `~/.ants/trails`
holds, which takes no tips. In `ants chat`, `/trail tips NAME` shows the same list in the pager. `ants trail rm NAME`
removes the trail's tips with it, saying how many: the trail first, then its tips and ratings, so that none left or put
while it goes outlives the removal, and run again on a trail removed already, it purges what is left of it. `--retire`
and `ants trail rm` need human credentials ([cli.md](cli.md#commands)).

```sh
ants trail tips review                  # live tips, best first
ants trail tips review --key review --all
ants trail tips review --retire k3f7q2ab
```

Each ant writes only its own tips and votes, under keys naming it; a human retires a tip under a retirement key no ant
writes, so a retired tip stays retired whatever its writer puts, and votes count only for the text they judged, so a
writer that rewrites its tip loses them; a human purges a trail's tips when removing the trail
([auth.md](auth.md#wire-acls-and-verification-invariants)). An ant's `remove_trail` purges none.

## Rating and finding trails

Tips tell how to walk a trail; ratings tell which trail to take. Each conductor rates the runs it conducted, and ants
choosing a trail for a task find the saved trails whose runs served such tasks.

**`rate_trail(run, outcome, task, why)`** rates a run the ant conducted once it ended or was stopped: `outcome` is
`worked`, `partly` or `failed`; `task` the task the run served, in a line (at most 300 characters), as later searches
would name it; `why` a concrete reason (at most 500). It rates each saved trail the run took, its route's, with the
SHA-256 of the script each leg pinned, and each saved trail the ant saved from the run with `save_trail`, with that
trail's current script. A trail the run took that is no longer saved is not rated, the answer saying so, so a rating
given after `ants trail rm` brings back none it purged. A rating of an untrusted run, one a webhook or schedule
started ([Trust](#trust)), counts as any other and is marked as an untrusted run's. One rating per run and trail: rating the run again replaces it, the answer naming the earlier outcome. A child
run is rated by its own id. A run of an inline script rates no trail until its script is saved; when it worked, the
answer names a saved trail already serving such tasks, else, on a trusted thread, suggests `save_trail`. A `partly` or
`failed` rating's answer points to `find_trails` for the task. The rating credits the run on [the map](#the-map) too.

**`find_trails(query?, from?, outcome?, limit?)`** lists the saved trails (the colony's and the conductor machine's)
for a task: those whose name and description match `query`, and those rated on a task matching it; given `from`, it
ranks the edges of the map leaving that place instead ([Searching and listing](#searching-and-listing)). Matching takes the words of each text
as [tips' search](#searching) does (lowercase, three characters or more, common English words left out), each reduced
to a stem by a light English stemmer (a plural, `-ing` or `-ed`, then a suffix such as `-ation`, `-ment`, `-ness`, `-er`
or `-ly`, then a final `e`, each only when three letters or more remain), and a text matches when it shares two of the
query's stems, or all of them when the query has fewer; a query without such words (as `CI` or `do it`) matches none,
and `find_trails` refuses it. In an HTTP URL the service name, repository or path and fragment are searchable, not
its scheme, domain suffix or forge account; for example, `https://anthub.quangle.net/quang/ants-web/pulls/10` adds
`anthub`, `ants`, `web` and `pulls`, not `https`, `quangle`, `net` or `quang`. Plain repository URLs on known forge
hosts also omit the account: `https://github.com/owner/ants` adds `github` and `ants`. An ordinary URL path such as
`/api/v1/version` keeps its first segment. Each trail's ratings on matching tasks are counted, a `partly`
as half worked and half failed, a rating older than 90 days or of a script other than the trail's current one weighing
half. The trails are ranked by their fit first. A trail whose name and description share two of the query's stems (or
all of a shorter query) fits closely when the weight of the stems it shares is at least seven tenths of the most any
such trail shares, a stem weighing `ln(1 + N/df)` for `N` saved trails of which `df` hold it: `test`, `fix` and `run`,
which most trails hold, weigh little, `flaky` and `intermittent` much, so a long description of common words is no
closer a fit than a short one naming what the trail is for. A trail sharing two stems but less weight fits less closely,
and one found only through its ratings' tasks, whose generic words (`test`, `pull`, `request`) match nearly any task
body, last. Within a fit they are ranked by a draw from each one's Beta(1 + worked, 1 + failed): proven trails mostly
win, and those with few ratings get tried. A description that names what the trail is for, and the repository when it
serves one only, fits the tasks it serves. The draws are seeded by the thread and the query, so a search repeated on a
thread ranks alike.
It lists `limit` trails (5 by default, at most 20), each with its description, saver, the share that worked over its
matching ratings with the counts, how many of them are untrusted runs', or `worth exploring` without any, and its 3
latest matching ratings with their outcome, `an untrusted run's` where it applies, age, task and reason; a rating dated
more than a minute ahead counts for nothing, here and in every listing, until then; the description, task and reason
show quoted, their line breaks and control characters escaped, so each stays on its line. Then it lists the places of
the map to start such a task at ([Searching and listing](#searching-and-listing)). On a trusted thread it ends noting
that a script of the ant's own runs with `run_trail(script: …)` and `save_trail` saves it once it works.

`ants trail list` adds the columns `RATINGS` (worked/partly/failed) and `LATEST` (the latest reason) when any trail has
ratings, `ants trail show NAME` the counts and the 3 latest ratings, each with its run, conductor, age, task and
reason, `ants trail runs` a `RATED` column (each trail's outcome) and `ants trail show RUN` the run's ratings; `--json`
carries them under `ratings`, and every listing shows a rating's task and reason on one line, as tips' text, control
characters left out. In `ants chat`, `/trail list`, `/trail show` and `/trail runs` show the same.
`ants trail rm NAME` purges the trail's ratings with its tips; an ant's `remove_trail` purges none, so a trail saved
later under that name inherits them. `find_trails` weighs them half, as of another script; a sage's review packet,
and the track record judging whether a sage's applied trail finding holds, count every rating under the name whole,
those of an earlier script, of a trail of the name removed before and older than 90 days included.

Each ant writes only its own ratings, under keys naming it; humans read them all and purge a trail's when removing the
trail ([auth.md](auth.md#wire-acls-and-verification-invariants)).

### The colony's saved trails for common work

The colony keeps saved trails for the shapes of work it repeats, general across repositories, so that a task-bound
attempt finds a trail that serves it: `fix-flaky-test`, `rebase-pr`, `docs-change`, `review-pr`, `code-change`,
`answer-review` and `ci-config-change`. Each names its args and the outcomes it ends with in its description, which
`find_trails` matches against the task; `code-change` also names a focused daemon, checker or wait bug with a unit
test, and `ci-config-change` names test sharding, binaries and wall-time measurements. Their steps carry the colony's
discipline: a verifier other than the author,
the repository's check on the exact head before any push, what was not run said plainly. `code-change` also reads the
latest task notes and PR discussion before arming: an open hold disarms an existing merge, unresolved checks leave it
disarmed, head drift (including drift observed while disarming) never arms it, and `arm: false` explicitly publishes an
unarmed PR for a decision. A failed publication step reports a known PR and tries to disarm it; if it cannot, the
merge remains visible. Pending
required checks may arm when the forge enforces them before merge; failed or unknown checks stay disarmed. The change
step reads holds before pushing; only a hold that forbids pushing stops it, and other holds still open a disarmed PR.
Without a verdict for the exact head after two reads it returns `no-verdict`, and checks reuse passing exact-head CI
or run one at a time locally. Their args and what the conductor does with each outcome are in
[contrib/skills/ants-common-trails/SKILL.md](../contrib/skills/ants-common-trails/SKILL.md), their scripts in the files
of `trails/` beside it; the repository's tests run
each to its end like the examples above (`crates/ants-node/tests/trail_guide.rs`, `crates/ants-node/tests/trail_daemon/guide.rs`).
They are saved by an ant (`save_trail`), so only that ant or a human replaces them.

## Storage

| Store | Kept | Holds |
|---|---|---|
| KV `ants_trails` | never expires | Saved trails, keyed by name: name, description, phases, places (each waypoint's description, what it takes, its outcomes and a freehand place's instructions, or the outcomes of a trail without waypoints), script, who saved it (a human or an ant) and when, and the run an ant saved it from. |
| KV `ants_trail_runs` | 37 days after the last write | Each conductor's runs, keyed under the conductor: `<ant>.<run>` the run's header (its route: each leg's trail or inline script, waypoint, the outcome its place ended with, args, first call id, start and steps; owner, origin, limits, state (a failed one's broken `limit`), spending, the goal and explorations of a run started for a goal or navigated, the grants its steps hold or whose runs told spending, thread, parent run, the step it spends from and its grant, the turn it waits on its navigator for (`navigation`: why, the navigator, the leg, since when, whether woken, a detour under way), times), `<ant>.<run>.session` the current leg's session record, the calls waiting and queued with the SHA-256 of its dumped session (`dump`), `<ant>.<run>.dump.<sha256>` each dumped session a run suspended in, put once, before the first record naming it, `<ant>.<run>.call.<n>` one journal entry per answered call (`{call, function, args, answer}`, call ids numbered on across legs), `<ant>.runs` the conductor's unfinished runs, `<ant>.steps.<thread>` a marker per step's thread (`{run, call, to, run_thread, label?}`), and `<ant>.on.<thread>.<step thread>` the same marker under the thread of the step's run, put with it before the step goes out; a `trail()` step, whose thread is its child run's, keeps the latter alone. An ant answering a step keeps `<ant>.answering.<thread>`, the runs it started answering the step on that thread. |
| KV `ants_trail_tips` | never expires | The [tips](#tips) left on saved trails and their votes, each under the trail and the ant that wrote it: `<trail>.<writer>.<id>` a tip (trail, id, writer, text, tip key, run, script's SHA-256, time written), `<trail>.<voter>.<writer>.<id>` a vote on it (voter, verdict, reason, the SHA-256 of the tip's text it judged, the SHA-256 of the script voted on, time), `<trail>._retired.<writer>.<id>` a human's retirement of it (the human, time), a key no ant writes. |
| KV `ants_trail_ratings` | never expires | The [ratings](#rating-and-finding-trails) conductors gave saved trails, `<trail>.<conductor>.<run>` one per run and trail: trail, conductor, run, outcome, task, reason, the SHA-256 of the script rated, time. |
| KV `ants_trail_map` | a conductor's records 91 days after their write; a human's never | [The map](#the-map): `<conductor>.<run>.<leg>` the move that entered each leg of a run (conductor, run, leg, place left, outcome, place entered, kind, mover, reason, time, untrusted, goal), `<conductor>.<run>.credit` the conductor's credit of the run (outcome, source `own` or `task`, task, reason, time), `_credit.<conductor>.<run>` a human's credit of it, `_mark.<edge id>` a human's pin or ban of an edge, `_retired.<place id>` a human's retirement of a place (place, human, reason, time), the id 16 hex digits of the place's SHA-256. |

`ants init` creates the five buckets, and `ants doctor` checks them. Each bucket keeps every message of a key, not
only the last, so a message a stream relayed onto a key ([auth.md](auth.md#wire-acls-and-verification-invariants))
hides no entry: readers skip it and take the last message the key's writer put. A run's states are `running`, `waiting` (on human
steps only), `stopped`, `done` and `failed`. Its records stay 37 days after their last write: 30 days of keeping plus
the longest wall time, so a finished run stays at least 30 days. The full layout is in
[architecture.md](architecture/stores.md#stores-and-subjects).

### Session records and dumped sessions

A run's session record changes far more often than its dumped session: the record is put again as each step goes out, is
marked sent, is answered or queued, while the dumped session changes only as the script suspends anew. The record names
its dumped session by SHA-256 (`dump`, its `session` left empty) and the dump is put apart under
`<ant>.<run>.dump.<sha256>`, once for each state, before the first record naming it, so the records put between two
suspensions repeat no state. A record put a day or more after the dump it names puts the dump again: as a key expires 37
days after its last put, a dump expires at most a day before the record naming it, and a finished run's session still
stays at least 30 days, for a resume. Until a restart the daemon's clock reads both ends of that day; after one, the day
starts from the put time the hub stored, so a daemon clock behind the hub's lengthens that bound by the skew. A daemon
stopped between the two puts leaves the dump unnamed, harmless, and the record before it naming the dump it was put
with; a dump put again is put under the same key. A restarted daemon reads the record, then the dump it names, each past
messages a stream relayed onto its key, and checks the dump's SHA-256: a dump missing or not matching its record leaves
the run unrestored, as a record that does not parse does, its records kept. A record holding its dumped session in
`session`, without `dump`, as daemons up to 0.17.0 put every record, is read as before, and the next record its daemon
puts names its dump.

Rollout and rollback:

- **Rollout:** each conductor's daemon puts and reads only its own runs' sessions, so daemons are upgraded one at a
  time, in any order, with no change to the hub, its buckets or permissions: an ant's grant covers its own keys,
  `<ant>.<run>.dump.<sha256>` among them. Runs under way continue from their records as stored.
- **No cleanup:** nothing removes the records already put, each holding its dumped session: the bucket keeps every
  message of a key, and its deletes and purges are denied. They expire 37 days after their last put, as every record
  of the bucket does; the bucket's size falls as they age out. No purge or compaction of the bucket is run, by hand
  or otherwise.
- **Rollback:** a daemon of 0.17.0 or earlier reads an unfinished run's record naming its dump as a record that does not
  parse: the run is tried again while that daemon lives, its records intact, and continues once a daemon of a later
  release runs again. Finished runs, their headers, journals and step markers read as before, by every version. Before
  downgrading a conductor's daemon whose runs must go on meanwhile, let them finish or stop them
  (`ants trail runs`, `ants trail stop RUN`) and resume them after upgrading again; or restore the snapshot taken
  before the upgrade ([operations.md](operations.md#restoring-a-snapshot-and-rolling-back)), which loses the runs'
  progress since.

## Restarts, stops and resumes

- **Restart:** an answer's journal entry is stored before its reply is acked, and a run's session and header before
  its steps go out. The run's header, holding what the reply charged, is stored after the entry and before the ack: a
  daemon stopped between the two loses the turns the reply spent, while what the reply told runs answering the step
  spent is charged when the reply is delivered again, a step's grant recording what was charged already. A restarted daemon continues every run its `<ant>.runs` lists: steps sent before wait on, steps
  never sent go out, answers stored past the session are given to the script. A goto stores the run's header with
  the new leg, gives up the steps of the leg left, then stores the new leg's session: a daemon restarted between the
  two gives up those steps, still in the stored session, before the new leg goes on; a stop before then gives them up
  with the current leg's, listing those in other ants' queues. A run whose records the daemon cannot read as it starts
  (the bucket out of reach, as on a leaf node whose uplink is not up yet, or a record that does not parse) is tried
  again while the daemon lives, after 2 s and up to 5 min apart, and at once on a reply to one of its steps or a stop
  of it; until then such a reply is not acked: it is delivered again, as a message whose handling failed is. An ended
  run whose end the daemon could not tell is tried again the same way. A navigator's detour is stored in the session
  first, as the call it waits on, and then on the header; its end on the header first, then in the session: a daemon
  restarted between the two finds the detour by its call, marks it on the header and waits on it, or, the detour ended,
  wakes the navigator again once, the fork's state kept.
- **Replay:** an absent snapshot is rebuilt from the current leg's pinned script, input, clock, seed and journal.
  The run fails on the first step that differs from the journal. A snapshot is Monty's versioned CBOR dump
  encoded as a base64 string in JSON, put apart from the session record that names it
  ([Session records and dumped sessions](#session-records-and-dumped-sessions)); the size cap applies to that JSON
  string, as held in the record.
  The worker restores only its current Monty dump version. An existing snapshot it cannot read, including
  an older binary dump or a legacy JSON snapshot, is preserved and the run fails without replay.
- **Stop:** `ants trail stop RUN` stops a run and its running child runs: no further step goes out and the replies of
  the steps waited on answer
  nothing. The conductor withdraws queued steps sent to itself and cancels running turns of those steps, freeing their
  harnesses and keeping their worktrees and uncommitted changes. A `stop_trail` call does not cut the turn or thread
  calling it, even when that turn answers a step of the run. The command lists steps at other ants, apart by state:
  `ants withdraw ANT MESSAGE` withdraws a queued step and `ants cancel ANT THREAD` ends a running one; only a human
  runs those commands. When the recipient's mark cannot be read, it lists both commands and says the state is unknown.
  The conductor stops a run it conducts the same way with `stop_trail`, the run then stopped by the conductor.
  An admin's `ants ant stop-trail ANT RUN` has the conductor's daemon stop it by [admin
  order](auth.md#admin-orders): unlike the request, which only a daemon up answers, the order waits for the machine's
  daemon while it is away and is recorded with the admin and time (`ants ant orders ANT`), its result listing the steps
  at other ants. A stop arriving while the run's script computes waits for the computation to end, and gives up
  the steps the run then waits on; the conductor's daemon tells it pending at once, and `ants trail stop` says so when
  the pass outlasts its 15 s wait. A stop takes effect once the run's record stores it: one that cannot be stored is
  refused with the storing's error, the run going on. Stopping a stopped run again also ends any of its own steps
  protected on an earlier call from that step's thread, and visits its stopped children too. It lists the steps still
  waiting at other ants, those whose messages went out and are neither finished nor withdrawn. Ending a parent run
  stops its still-running children, ending their steps the conductor sent itself too. Wall time keeps running while
  stopped: past it, the run fails on its wall time, its error ending `while stopped by <who>`, quietly: no end message
  to its owner, no rating invitation and no prompt of its conductor. `trail_status` and `ants trail show` still show
  it, and `ants trail resume RUN --wall DUR` continues it.
- **Resume:** `ants trail resume RUN` resumes a stopped run, or one whose record names the limit it failed on (its
  steps, turns, wall time or compute; one failed on its memory is refused, as is one failed on its session size
  unless the request raises it), from
  its last stored session, resuming its child runs stopped or failed on a limit too (a child that left no record starts
  anew); the steps waited on go out anew, on new threads,
  and so do the calls refused since that session, as one past the run's steps: a run failing on a limit deletes their
  errors from its journal. Limit flags replace the run's limits they name, within the
  maxima. The steps sent anew count no step again, a resume tried again after its records were stored in part
  included. A run done, failed otherwise, running or waiting is refused. A run's stops and resumes are taken one at a
  time, however asked: a second resume asked beside one is refused as the run is no longer stopped, and a stop asked
  while a resume is under way stops the resumed run. A run continued from its records, by a firing delivered again or
  after a restart, is continued one at a time with these too, so a resume beside it resumes it once. An admin's `ants ant resume-trail ANT RUN`
  resumes it by admin order the same way, limit flags included.
- **Paused conductor:** a conductor paused ([config.md](config/pausing.md#pausing-an-ant)) starts no run: `ants trail run`,
  `run_trail` and a schedule's trail firing that reaches it are refused with `ANT is paused and starts no trail run:
  'ants resume ANT' resumes it`. Its runs make no pass while it is paused, so none sends a step; the replies already
  taken wait, and each run woken meanwhile makes its pass once the conductor resumes. A pass under way as it pauses
  ends first. Wall time keeps running while paused.
- **Retirement:** a conductor retired (`ants retire`, a retire order, `retire_ant`) or revoked whole (`ants auth revoke
  ANT`) ends its runs, as no daemon conducts them any more: each running, waiting or stopped run fails, its error
  naming the retirement, and its owner is told on the run's thread. The conductor's daemon ends them as the retirement
  stops the ant, before leaving the colony, waiting up to 1 min. Runs it left unfinished, its daemon away, end once a
  revocation leaves the ant no live key and the colony shows no daemon serving it: where the account key is, the
  revocation's cleanup (with [temporary credentials](auth.md#issuing-and-revoking-credentials) scoped to the ant)
  marks each run failed, tells its owner on the run's thread as the conductor, and empties the conductor's
  `<ant>.runs`.

```sh
ants trail runs
ants trail stop 0198c4
ants trail resume 0198c4 --turns 400 --wall 2d --follow
```

`/trail stop RUN` and `/trail resume RUN [--steps N] [--at-once N] [--turns N] [--wall DUR] [--explore N] [--autopilot
on|off]` in `ants chat` stop and resume a run the same way, a stop that leaves steps in other ants' queues showing in the pager what `ants trail stop`
prints, and a resume's options replacing the run's limits they name as `ants trail resume`'s flags do.

## Workers

Each start or resume of a script runs in a fresh worker, the `ants-node` binary started as `ants-node subprocess` with an empty
environment, which computes until the script waits on its steps, ends or raises, and exits: an idle daemon runs no
worker. `[trails] workers` in the config file caps the workers computing at once across a daemon process's runs
(default 4, 1 to 16), bounding the memory and CPU trails take beside the harnesses ([config.md](config/trails.md#trails)):

```toml
[trails]
workers = 4
```

A worker that cannot start, crashes, or whose exit status or output cannot be read is tried again, the run unchanged,
after 1 s and up to 1 min apart; a run whose workers crash 3 times in a row, as a stack overflow's abort brings again,
fails, its owner told. A worker past its compute or memory limit, one writing a response larger than its request
takes, or one that exits normally with a response the daemon cannot read, fails the run, as the same request would bring the same again.

`ants-node doctor` starts the installed daemon service's program, else its own node binary, as a daemon does, with a request it
refuses before running anything. `ants-server setup` and `ants-server doctor` use the same check when the config lists ants:
without an installed daemon unit, they look for the companion `ants-node` beside `ants-server`, then in `~/.ants/bin`
and on `PATH`; a missing node fails the check rather than starting `ants-server subprocess`. Service doctor omits the
check when no ants are configured. With a human's credentials the full doctor lists the runs stuck: those stopped or failed on a limit
(steps, turns or wall time, as their records say) that `ants trail resume` may still continue, naming the limits to
raise; those whose steps went to ants not in the colony, naming `ants trail stop`; those running or waiting over
5 min past their wall time, which the conductor's daemon does not drive, naming `ants trail stop` or a restart of that
daemon; and those whose conductor is not in the colony, naming the daemon to start and, for a retired or revoked
conductor, `ants auth revoke ANT` where the account key is, which ends its runs
([cli.md](cli.md#identity-setup-completions-and-doctor)).
