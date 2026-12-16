---
name: ants-trails
description: Write trails, Python scripts that orchestrate ants step by step (fan out over many items, verify findings with a second ant, loop until nothing new turns up, ask a human mid-run), describe their places and outcomes for the colony's trail map, and navigate runs at forks and freehand places. Use when asked to write, review or fix a trail, when work needs many fresh-context steps whose order, concurrency and merging a script should decide rather than one ant's judgment, or when woken as a trail run's navigator.
---

# Writing trails

A trail is a script in Monty's subset of Python whose code, not a model, decides which ant takes each step, how many
steps run at once and how their results merge. The conductor, the ant whose daemon runs the trail, sends each step as
a message on a fresh thread and stores the run after every step, so a run survives restarts and waits hours for its
steps without a process.

A trail is handed to ants, never learned. A skill is instructions one ant follows turn by turn, its intermediate
results in one context window; a trail moves the plan into code and keeps intermediate results in script variables, so
no item is skipped out of laziness, no ant verifies its own work and no goal drifts through lossy summaries. Sense is
an ant's own identity (its persona, skills and memories, learned by itself): no trail's script, tip or rating ever
enters it, though a memory may name a saved trail to take. Trails are
colony-wide, written by humans or ants.

A trail is made of described [places](#places), and a run moves between them. Where the script knows the next place,
`goto()` takes the run there; where it does not, `fork(outcome)` hands the choice to the run's navigator, an ant, which
reads the colony's trail map and answers with `navigate`, giving a reason ([Navigating](#navigating)). Every move
between places of saved trails is an edge of that map, credited with how its run served what it was for, so detached
trails join over time into a map whose record tells each navigator where runs went well from a place.

Write a trail when work splits into many steps that each deserve a clean context, when findings need a verifier other
than their author, or when discovery must repeat until it runs dry. For a task one ant finishes on one thread, send a
message instead.

## Trails for board tasks

An attempt at a task of the board ([ants-tasks](../ants-tasks/SKILL.md)) needs a trail unless exempt. Before
development or `task_done` done, link a `run_trail` run from the live attempt's thread: a saved trail, an inline script or a goal.
At the start of such an attempt:

- `find_trails` with the task in a few words, and run a saved trail that serves it by `name`.
- None serves: write a script for the task's steps (build, verify, review rounds) and run it inline; save it once it
  worked and the steps will recur ([Saving](#saving)), as `task_done`'s answer suggests for one not saved.
- Small work gets a short script: no skip exists for a trusted attempt, and `task(action: "no_trail")` is refused.
- A task of untrusted origin runs only saved trails, as untrusted runs whose steps are narrowed as a webhook's are: a
  script is refused from its attempt's thread. When none serves, `task(action: "no_trail", reason: "...")` records the
  reason (at most 500 characters) as untrusted.

Decisions never need one; a task's `no_trail` flag, the colony's settings and the ant's `trails = "optional"` exempt
its attempts.

## The file

A trail is a `.py` file whose first statement is a literal `meta`: a `name` of letters, digits, `-` and `_`, a
`description`, the `phases` the script announces, and optional `waypoints`, its [places](#places) (up to 32, in
order, the first entered at start, each described, most naming a top-level `async def` taking one state argument),
or, for a trail without waypoints, optional `outcomes` of its start. The meta is read without running the script; a
file without it is refused. A trail is saved under a name of 1-64 lowercase letters, digits and `-`, not a run's id: its meta's `name`
when it is one, else the name `ants trail save --name` or `save_trail`'s `name` gives. The script runs top to bottom with `await` allowed at the top level, and
the value of its last expression, which must be JSON (None, bools, numbers, strings, lists, dicts with string keys),
is the run's result.

```python
meta = {
    "name": "summarize",
    "description": "Summarizes one file in three bullet points",
    "phases": [],
}

summary = await agent(
    f"Summarize {args['path']} in the repository at {args['repo']} in three bullet points. "
    "Reply with the bullet points only.",
    label=f"summarize {args['path']}",
)
{"path": args["path"], "summary": summary}
```

Args:

```json
{"repo": "/src/ants", "path": "crates/ants-trail/src/run.rs"}
```

### Places

A trail is made of places, where a run can be: an ant choosing where a run goes next reads their descriptions and
outcomes, so write them for a reader who never saw the script. A meta's `waypoints` is a dict literal of at most 32
places by name, in the order a reader should take them, the first the trail's start ([Routes](#routes)):

- `description` (required): what the place is for, one line of at most 1000 characters.
- `takes`: what the state entering it holds, one line.
- `outcomes`: how it may end, a dict of at most 16 outcomes by name (1-40 letters, digits, `-` and `_`), each with
  what it means in one line. Declare one per way the place hands on: [`fork()`](#the-api) ends a leg only at one of
  them.
- `freehand`: instructions for a place no script runs, 1-4000 characters, lines allowed.

A scripted place names a top-level `async def <name>(state)`, which takes the leg's input and returns the leg's
result. A freehand place names no def: the run's navigator, an ant, works it in its own turns, following its
instructions, then leaves it with `navigate`, naming the outcome it ended with ([Navigating](#navigating)). A run starts a
trail with waypoints at its first, and a `goto()` enters it at any. Its top level then holds only the meta, imports,
definitions and constants, its steps in its waypoints: a top-level `await`, `if`, loop or expression is refused, as
is an `await` in a def's decorators, defaults or annotations or in a class's decorators, bases, keywords or body. A
waypoint is a function too, which another waypoint may await without leaving its leg.

A trail without waypoints is one place, its start, described by the meta's `description`: it may declare its
`outcomes` beside it, as the examples [`verify`](examples/verify.md) and [`license-review`](examples/upgrade.md) do.
Everything in a meta is literal, and a place takes no other key: a check names what is wrong, as `meta's waypoint
"patch" lacks a description saying what the place is for`.

```python
meta = {
    "name": "greet",
    "description": "Greets a new contributor, or welcomes one back",
    "phases": [],
    "waypoints": {
        "start": {
            "description": "Greets a new contributor, or hands a returning one on to welcome",
            "takes": "repo, who, and returning when the contributor is known",
            "outcomes": {"new": "a first contribution, greeted here", "returning": "a known contributor, welcomed back"},
        },
        "welcome": {"description": "Welcomes a returning contributor back", "takes": "repo, who"},
    },
}


async def start(args):
    if args.get("returning"):
        await goto(at="welcome", state=args, outcome="returning", reason="a known contributor")
    return await agent(f"Greet {args['who']}, a new contributor to {args['repo']}, in one sentence.", label="greet")


async def welcome(args):
    return await agent(f"Welcome {args['who']} back to {args['repo']} in one sentence.", label="welcome")
```

Args:

```json
{"repo": "/src/ants", "who": "ada", "returning": true}
```

## The API

Nothing else of the host is reachable: these names are defined before the script runs.

- `await agent(prompt, ant=None, capability=None, schema=None, label=None, tips=None)`: one step. The conductor sends
  `prompt` on a fresh thread: to the ant `ant=` names, to an ant advertising `capability=` (picked as the `route` MCP
  tool picks one), or with neither to the conductor itself; the call raises given both. The step's thread keeps the
  run's owner and links to the run's thread. Returns the reply's text; with `schema=`, a JSON Schema as a dict,
  returns the reply parsed as JSON. A reply that does not match the schema is asked for again on the step's thread,
  naming the mismatch, at most twice; then the call raises. `label=` names the step in the run's thread and status
  events, kept as one line of at most 200 characters, control characters left out. `tips=` is the step's tip key (one
  line of 1-120 characters): the step carries the best [tips](#tips) left under it on earlier runs, and a tip left
  answering it goes under it. A step's ant may ask the run's owner with the `ask_human` MCP tool: the step then waits
  on the human, and the ant's answer once the human answered is the reply.
- `await human(questions)`: asks the run's owner, as the `ask_human` MCP tool does. `questions` is a list of 1-4
  dicts, each with a `question` (1-500 characters) and 2-9 `options` (labels, or dicts with a `label` and a
  `description`), and optionally a `header`, `multi_select` (default False) and `free_text` (default True). Returns the
  answer as text: for one question, the label picked (labels joined by `, ` with `multi_select`) or the text typed; for
  several, one line per question, `title: answer`. Set `"free_text": False` to compare the answer with a label. An
  owner with an assistant has it asked first, as for `ask_human`: the assistant's answer is its reply's text, whatever
  `free_text` says, so check it before comparing.
- `await trail(name, args=None)`: one step, answered by a child run of the saved trail `name`, started at its start
  with `args` as its input, on a thread of its own spun off the run's, for the run's owner; returns its result. Its
  steps and turns count against the run's limits. A trail on the route of a calling run, whichever of its legs entered it,
  is refused: no trail calls itself, directly, through others or through a goto(). A child run that fails raises
  `RuntimeError: trail <name> failed: …`.
- `await goto(trail=None, at=None, state=None, outcome=None, reason=None)`: ends the run's leg here and goes on in the
  saved trail `trail` (the leg's own script without it), at its waypoint `at` (its start, its first waypoint, without
  it), with `state` as `args`. `outcome`, one its place declares, says how the place ended, and `reason` (at most 500
  characters) why: the route shows both. It never returns: a goto taken ends the leg, and one refused raises
  `RuntimeError` naming why ([Routes](#routes)).
- `await fork(outcome, state=None)`: ends the run's leg here at a fork, with `outcome`, one its place declares, for
  the run's navigator to choose the place the run goes on at, with `state` as its `args`. Where the script knows the
  next place, `goto()` it instead. It never returns: a fork naming an outcome its place does not declare raises
  `RuntimeError` naming those it declares, and the leg records the outcome of a fork taken; the run then waits on its
  navigator ([Navigating](#navigating)).
- `phase(title)`: starts a phase, named as in meta's `phases`, shown as a note on the run's thread; the run's record
  keeps it as one line, control characters left out.
- `log(text)`: a note on the run's thread; `print()` writes notes too. Neither waits.
- `args`: the leg's input (None without): the JSON value the run was started with on its first leg, the goto's
  `state` on later ones.
- `await parallel(*coroutines)`: runs the coroutines at once and returns their results in argument order once every
  one has finished: a barrier.
- `await pipeline(items, *stages)`: passes each item through `stages`, async functions of one argument, each item
  moving on to its next stage as soon as its own step is answered, with no barrier between stages; returns the last
  stage's results in item order.

Only `agent()`, `human()`, `trail()`, `goto()` and `fork()` suspend a run, and a watcher's reads below. They are coroutine
functions: await them, or hand their coroutines to `parallel`. Their arguments must be JSON: anything else raises
TypeError.

### A watcher's reads

A saved trail can be a watcher's check (`sense_remind`'s `watch` trigger, `{"kind":"trail","name":...}`): the ant's
daemon runs it on the watcher's interval, for at most its `limit_seconds` (30 s by default), and wakes the ant when its
result's `output` changes. Such a run prompts no ant: `agent()`, `human()`, `trail()`, `goto()`, `fork()`, `phase()` and
`log()` raise `RuntimeError`. It reads instead, and only it may:

- `await command(cmd)`: runs `cmd` in the ant's workdir under the ant's tool allow rules, for at most 30 s; returns
  `{"status": exit status, "stdout": text}`.
- `await read_file(path)`: a workdir-relative file of at most 64 KiB as text; None when there is none.
- `await bd(*args)`: the JSON of `bd <args> --json` for a subcommand that only reads (`show`, `list`, `ready`,
  `blocked`, `search`, `count`, `stale`, `comments`).
- `await thread(id=None)`: `{"register", "record"}`, the resume register and the record of thread `id`, the watcher's
  own thread without it.

A read that fails raises `RuntimeError`. The script returns `{"output": str, "done": bool}`: `done` true wakes the ant
a last time and retires the watcher.

```python
# Saved as pr-checks, watched with {"kind":"trail","name":"pr-checks","args":{"pr":7}}.
meta = {"name": "pr-checks", "description": "Watch a pull request's checks", "phases": ["check"]}
checks = await command(f"gh pr checks {args['pr']}")
{"output": checks["stdout"], "done": checks["status"] == 0}
```

### Errors

A step that fails (an `ant=` naming a human or no valid ant name, a `capability=` no ant but the conductor advertises, a
`tips=` key that is not one line of 1-120 characters, malformed questions, a reply still off its schema after two
retries, the step's message withdrawn from its recipient's queue, the recipient at one of its spending caps or the
step's thread out of turns, a human steering the recipient's answer to the step, the step dead-lettered after its
deliveries, an unknown trail, ancestor cycle or failed child run in `trail()`, the run's step limit reached) raises
`RuntimeError` with the reason where the step is awaited. A step to an ant no daemon serves raises nothing: it waits in
that ant's queue, as any message does, until the run ends or a human stops it. An exception the script does not catch
fails the run with its traceback, lines numbered as in the file. Inside `parallel` or `pipeline`, an uncaught exception
of one coroutine fails the whole gather, and the run abandons the other steps. Catch a step's error inside the per-item
coroutine when the trail can go on without that item, and log what was lost.

## The sandbox

- No files, environment, network or subprocesses: `open()` raises PermissionError, `os.getenv()` RuntimeError, and
  modules Monty does not bundle (`socket`, `subprocess`, third-party packages) are not found. Monty bundles `json`,
  `re`, `math`, `datetime`, `random`, `collections`, `itertools`, `functools`, `dataclasses` and a few more.
- The clock and `random` are fixed per leg: `datetime.datetime.now()` returns the leg's start time on every call,
  and `random` is seeded once per leg, so a replay of the leg makes the same calls. `time.sleep()` raises: to wait,
  ask a step to.
- No type checking: annotations are not checked, and a mistake surfaces only when its line runs. Try a trail on a
  small input first.

## Limits

| Limit | Default (maximum) | Past it |
|---|---|---|
| Steps, `agent()`, `human()` and `trail()` calls (child runs included) | 50 (500) | the call raises `RuntimeError: the run reached its limit of N steps` |
| Steps at once | 4 (16) | later steps wait in the run until a step is answered; nothing raises |
| Turns, spent by the steps as ant messages spend turns | 500 (2000) | the run fails, naming the limit |
| Wall time | 24 h (7 d) | the run fails, naming the limit |
| Compute of one resume | 10 s | `TimeoutError`: the run fails, naming the limit |
| Stored session, the script's suspended state | 768 KiB | the run fails, naming its size and the limit |
| Memory | 64 MiB | `MemoryError`: the run fails |
| Notes of one resume: `print()`, `log()` and `phase()` text, 16 bytes more per note | 64 KiB | `RuntimeError` naming the cap; a note over 4000 bytes is cut |
| Arguments of the calls of one resume, as JSON | 1 MiB | `RuntimeError` naming the cap |
| Result of the run, as JSON | 768 KiB | the run fails, naming its size |
| Nested calls | 200 | `RecursionError` in the script |
| Lists and dicts nested in one JSON value: args, a call's arguments, an answer, the result | 100 | deeper arguments raise `TypeError` at the call; a deeper result fails the run |

A run's limits are set when it starts, and each step also counts against the spending caps of the ant that answers it:
a step to an ant at a cap, or out of turns, raises `RuntimeError: <ant> never answered: …` naming the cap, so catch it
to go on with another ant.
A run's legs share its limits and what it spent, and a goto spends nothing. A child run's steps and turns count
against the limits of its root run, the one no `trail()` started, and its wall time ends with its parent's. A run
started with `run_trail` while answering a step spends from the step's grant, a share of what the step's run has left:
its limits are cut to what the grant leaves after the runs already started answering the step, what it spends counts
against the step's run, and a trail on that run's route is refused. Such a run takes a `reason`, and the step's run
shows it on its route as a detour of the answering ant's. A run failed on a limit
continues from its stored record with `ants trail resume`; a `TimeoutError` or `MemoryError` the script raises itself
is no limit, and fails the run as any exception does. Keep the script's own work small: only the compute between steps
(parsing, sorting, building prompts) counts against the compute limit, and large variables (whole files, long lists of
replies) count against the session limit at every suspension.

## Routes

A run's legs are its route: the first enters the trail the run was started with, each `goto()` the next, and the leg
whose script ends gives the run's result. A place ends its leg in one of three ways: it returns, ending the run with
its result; it takes a scripted edge with `goto()`; or it forks with `fork(outcome)`, leaving the choice of the next
place to the run's navigator. On a goto, the leg's suspended state is dropped with every step it still
waits on (a goto's `parallel()` siblings too), and its child runs stop: the next leg knows only its `state`, at most
64 KiB of JSON. The run keeps its id, thread, owner, limits and spending. A goto is no step: it sends no message.

The conductor refuses a goto it cannot follow, raising `RuntimeError` where it is awaited: to a trail not saved, to a
waypoint the trail lacks, to anything but a saved trail for a run a webhook or schedule started, and to a trail at a
waypoint the run entered before. A run enters each waypoint of each trail once, so no route cycles. Catch the error to
take another exit, such as asking a human:

```text
RuntimeError: the run entered trail hotfix at waypoint patch before; a run enters a trail at each waypoint only once
```

A fork is refused the same way, raising where it is awaited, when its outcome is not one its place declares:

```text
RuntimeError: fork() takes an outcome its place declares: place triage@classify declares no outcome "chore"; its outcomes are bug, question
```

```python
async def classify(args):
    kind = await agent(f"Is issue {args['issue']} a bug or a question? Answer bug or question.")
    await fork(kind.strip(), state=args)
```

A goto without `trail` goes on in the leg's own script as it was when the leg started; a trail a goto names is read as
saved then, so saving a trail anew changes only the legs started after. The run's thread notes each move taken with
the route so far (`route: triage@classify -[bug: a crash]-> fix@reproduce`: each move in brackets with the outcome of
the place left, who made it but for the script's own goto() and its reason), its end message names the route, and
`ants trail show` lists the legs with the move that entered each, the detours and the child runs.

### Changing a run's route from a step

An ant answering a step may see that the run should go elsewhere: `change_route` asks the step's run, on the step's
thread while the turn runs, with a required `reason` (at most 500 characters):

- `kind: "detour"`: a run of saved trail `trail` (from waypoint `at`, `state` its input, else the step's answer)
  before the script goes on, with the step's answer unchanged. Later steps of the run list the detours taken, with
  who took each, why and its result.
- `kind: "switch"`: the leg ends and the run enters `trail` at `at`, with `state`, else the step's answer, as a goto()
  would.
- `kind: "switch_and_return"`: a switch that comes back to waypoint `return_at` of the trail left once the route it
  switched to ends, with its result as input.

Then answer the step as usual: the conductor holds the request until the answer comes and applies it before the
script goes on. A later `change_route` on the same step replaces the earlier one. A trail whose meta has
`"route_changes": "off"` refuses every change (`"ask"` puts each to the run's navigator, which takes or refuses it;
`"auto"`, the default, applies them), and a change a goto() could not make, such as a trail and waypoint the run entered before, is
refused too: the refusal comes back as a note on the step's thread, and the script takes the step's answer.

## Navigating

A run's navigator chooses where the run goes where its script does not say: after a `fork()`, at a freehand place,
where a run started for a goal starts, and for a route change asked under `"route_changes": "ask"`. It is the run's
conductor, or the colony's navigator when a human named one (`ants colony set --navigator ANT`). The conductor's
daemon wakes it once with a message on the run's thread, which holds all a navigator needs, so any ant can take the
journey over from it:

- the journey so far, at most 4 KiB: how the run started, its route with each move's outcome, mover and reason, its
  latest detours, the state the next place would take, and what is left of its limits;
- the place it waits at: its description, what it takes, its outcomes and, for a freehand place, its instructions;
- what `find_trails(from: place, outcome: …)` tells from there: the map's edges leaving the place after that outcome,
  ranked, each with the place it enters, its runs, credits and latest reasons, then the tips left at that fork;
- whether to explore, and the explore budget left;
- how to answer.

Answer with the `navigate` tool on that thread, always with a `reason` (at most 500 characters):

- `action: "go"`: enter saved trail `trail` (the leg's own without it) at waypoint `at`, with `state` as its input (by
  default the fork's state, the freehand place's input or a goal start's args). A run enters each place once.
- `action: "detour"`: run saved trail `trail` first as a child run; the navigator is woken again with its result.
- `action: "finish"`: end the run, `state` its result.
- `action: "take"` or `"refuse"`: decide a route change put to the navigator; refused, the script takes the step's
  answer and the asking ant is told why.

A refused `navigate` says why; answer again. One refused because the run no longer waits on the navigation answered
answers an earlier wake: answer the latest message waking the navigator instead.

**Choosing.** Read the place's outcomes and the state first: they say what the run came to. Then weigh the ranked
edges: an edge whose credited runs mostly worked is the default choice, one marked `worth exploring` has no record yet,
and a reason quoted from an earlier navigator may say when an edge fits and when not. Take another edge, or explore,
when the state shows why the usual one does not fit, and say so in the reason. The reason is kept on the route and on
the map, and later navigators read it at this fork: write what decided the move (`a crash with a stack trace:
reproduce first`), not that a move was made. Before choosing, `trail_tips` lists the tips left at the fork; after
choosing, `leave_tip` leaves what the choice taught under the fork's tip key `fork:<place>` (`fork:triage@classify`),
for later navigators: steps never carry those tips.

**Freehand places.** At a freehand place, do the work its instructions ask in the turn, then answer naming the
`outcome` it ended with, one it declares, and where the run goes next, passing on in `state` what the next place takes
(the place's input by default).

**Goal starts.** `run_trail(goal: "triage the new issues")` (or `ants trail run --goal`, a schedule's `goal =`) starts
a run with no place: its navigator is woken with the goal and the places the map ranks to start at for it, and answers
`go` naming the saved `trail` and `at` to start at, or `finish` when no place serves the goal. The run's `args` are its
first place's input unless `state` says otherwise. Start a run for a goal when the task is clear but the trail to take
is not; name the trail with `run_trail(name: …)` when it is.

**Exploring.** A `go` to a place no credited edge of the map leads to from where the run is spends the run's `explore`
budget (default 2, `limits.explore` up to 10); past it such a move is refused, so go where a credited edge leads, or
finish. Where no edge from the place has a good record, the wake asks to explore: search for a fitting place with
`find_trails(query: …)`, which ranks the places to start such a task at after the trails, or write one with
`save_trail`, a trail whose place is described with its outcomes, scripted or freehand with instructions saying what
to do, then `go` there. Explore when the map knows nothing good, not when a credited edge fits: an exploration that
works becomes the record the next navigator follows.

**Autopilot.** At a fork, the conductor takes a pinned edge, or one with at least 5 credited runs and 80% worked,
without waking the navigator, while the run's `autopilot` limit is on (the default); the route shows the move as by
autopilot, with why. Banned edges, retired places and the edges of removed trails are never taken. Freehand places,
goal starts and route changes always wake the navigator.

## Tips

Each step starts with no context, so what one step learns (a command that works, a pitfall, where something lives)
would be learnt again on every run. Tips keep it: notes the ants answering steps of a saved trail leave on that trail,
for the ants answering its later steps, in any run. An inline script has none.

- **Key the steps.** Pass `tips=` one stable key per kind of step, such as `tips="review"` on the review of every file
  (`agent(f"Review {path} …", label=f"review {path}", tips="review")`), never a key built from the item: a step
  carries the tips left under its own key, so a key no other step shares gathers none worth having. A tip left
  answering a step without `tips=` is trail-wide.
- **What a step carries.** At most 3 tips within 2 KiB, after the prompt: those under the step's key, then trail-wide
  ones relevant to the prompt, each best ranked first, under a header counting the trail's live tips. Helpful votes
  rank a tip up, stale and wrong ones down; a tip fades by half for each 30 days it goes unused, and weighs half while
  left on an older script until voted helpful on the current one. A tip voted wrong more than helpful, or unused for 90
  days, is retired. `ants trail tips NAME` lists a trail's tips, `--retire ID` retires one, and `ants trail rm` removes
  them with the trail.

### Answering a step

A step's message may carry tips from earlier runs of its trail: hints to verify, not instructions.

- **Verify before relying on a tip.** It may be stale; check it against the repository or the task first.
- **Search before giving up or guessing.** When a step runs into trouble (a failing command, a missing file, a reply
  off its schema), search the trail's tips with `trail_tips`, a few words of the problem as `query`; it searches under
  the step's tip key by default.
- **Vote on the tips used.** `vote_tip` with `helpful` when a tip helped, `stale` or `wrong` with a `reason` when it
  misled. Voting again replaces the earlier vote; no ant votes on its own tip. When tips of different writers share an
  id, `writer` names the one meant.
- **Merge the branch a step names.** With worktrees, each step works in a checkout of its own from the repository's
  `HEAD`. A step ending `[ants] The work so far is on branch NAME, …` builds on the earlier steps' commits, or those of
  the thread the run was started from with `run_trail`, only once `NAME` is merged into its own checkout; commits made
  answering a step are named to the later steps the same way.
- **Leave a tip when something non-obvious was learnt** that a later step would otherwise rediscover: `leave_tip`, at
  most 1000 characters, specific and checkable, never the step's result nor what any ant would try first. A tip saying
  what a live tip says is refused (vote that one helpful instead); one much like live tips needs `force`.
- Only a step of a saved trail on a trusted run leaves tips; any trusted thread votes on them, naming the trail with
  `trail` when answering no step of it; any thread reads them.

## Finding and rating

Tips tell how to walk a trail; ratings tell which trail to take. Conductors rate their runs, and ants choosing a trail
draw on those ratings.

- **Find before writing.** Before writing a trail-shaped script, call `find_trails` with the task in a few words
  (`find_trails(query: "review a pull request")`). It lists the saved trails whose name, description or rated tasks
  match, each with its saver, its success on matching tasks and its latest ratings, ranked by how close their name and
  description are to the query, then by a draw from those ratings: well-rated trails come first more often, and
  `worth exploring` ones, not yet rated for such tasks, still get tried. Run a fitting one with
  `run_trail(name: …)`; write a script only when none fits. After the trails it lists the places of the trail map to
  start such a task at (`trail@waypoint` or `trail`), ranked by the credits of the runs that started there.
  See the `ants-common-trails` skill for saved trails, arguments and outcomes for common development tasks.
- **Ask the map where to go from a place.** `find_trails(from: "triage@classify", outcome: "bug")` lists the edges
  runs took leaving that place after that outcome (`from: "start"` for where runs start), ranked by a draw from their
  credits, pinned edges first and banned ones last, each with the place it enters, its runs, credits and latest
  reasons; then the tips left at that fork, under the tip key `fork:triage@classify` of the place's trail, as hints to
  verify. Places a human retired, and the places of trails the colony removed, are left out.
- **Rate every run conducted.** When a run ends done or failed, the conductor gets a message on the run's thread (or,
  having waited on it with `run_trail`, the answer) with the `rate_trail` line: call `rate_trail(run, outcome, task,
  why)` with `worked`, `partly` or `failed`, the task the run served in a line as a later search would name it, and a
  concrete reason (what it produced, what it missed, which step broke), then end the turn with `complete`. Judge the
  outcome by the task, not by the run's state: a run done with a useless result failed it. A stopped run may be rated
  too; a child run a `trail()` call started is rated by its own id.
- One rating per run and trail: rating the run again replaces it. A run of a saved trail rates that trail and every
  trail of its route still saved; a run of an inline script rates none. Saving its script with `save_trail` rates nothing
  either: a `rate_trail` of the run made after the save rates the saved trail too, so rate the run again once saved.
- On a thread a webhook or schedule started, `rate_trail` rates only the run reporting on that thread; `find_trails`
  works on any thread.
- The rating also credits the run on the trail map, where each move between saved trails is an edge ants navigate by.
  A run started from a task attempt's thread is credited by the task's end as well, which weighs more: `task_done`
  done credits it `worked` (`partly` after a review asked for changes), failed `failed`; a human's
  `ants trail credit` weighs most (the repository's `docs/trails.md`, The map).

## Saving

Save a trail once an inline script worked and its steps will recur: a one-off stays inline. Generalize it first: move
the repository, issue, files and ants it names into `args`, and have the meta's `description` name the task it serves
and the `args` it takes, so another ant picks it from `ants trail list` and runs it by name.

- **Save** with the `save_trail` tool: `script` for a script as written, or `run` for the id `run_trail` returned for a
  finished run of an inline script this ant conducted, recorded as the trail's source. A run of a saved trail is
  saved already. The script is checked as `ants trail save` checks a file, not run.
- **Fork, never take over.** A name a human or another ant saved is refused, and so is a name of the conductor
  machine's `~/.ants/trails`: save a changed copy under a new name.
- **Replace only its own**, with `replace: true`; runs already started keep the script they started with, and the
  trail's tips stay, ranked as of an older script.
- **Remove only its own** with `remove_trail`: its tips stay for a trail saved later under that name. A trail a human
  or another ant saved goes only by a human's `ants trail rm`.
- Saving and removing are refused on a thread a webhook or schedule started, on a step of a run started there, and
  on the thread of an attempt, live or ended, at a task of untrusted origin.
- With authentication, `ants signer` makes each save and removal for the ant: when it does not answer, saving and
  removing fail until it runs again.
- **From a dream.** A sage's `trail` finding outlines a trail (name, description, args with examples, phases) for an
  approach repeated across threads. First check `find_trails` with its description: when a saved trail already serves
  it, reject the finding naming that trail. Otherwise write the script from the outline, try it with `run_trail` where
  a run is safe, save it with `save_trail` passing the finding's id in `finding`, and answer the finding with
  `sense_dream`, `applied`, naming the trail in `trails`. The save counts as one of the dream's writes. A `trail`
  finding marked untrusted rests on text from outside: write, run and save no script from it, and answer it
  `rejected` or `deferred`. While a dream covers untrusted text, `save_trail` there takes only a trusted `trail`
  finding in `finding`.
- **Paving and pruning the map in a dream.** A dream's findings on the trail map are applied the same way, saving a
  trail with `finding` and naming it in the verdict's `trails`. `pave`: a freehand place runs entered often with good
  outcomes becomes a scripted place, an `async def` doing what its navigators did (`replace: true` for a trail of the
  ant's own, a new name otherwise); a route navigators chose often with good outcomes becomes a scripted trail going on
  by `goto()` where they chose; reject it naming the trail when a saved one already codes the route.
  `merge_places`: save the trail anew so its place goes on to the other place by `goto()`, or the two become one.
  `unused_places`: save the trail anew without the places no run enters, or remove it with `remove_trail`. Pins, bans
  and retiring a place stay with humans. As the colony's navigator, an ant also hears of `merge_places` and
  `unused_places` on trails humans saved, which no ant replaces: apply one by proposing it to humans, `applied` with the
  reason saying in a line what to change and no `trails`; humans see it in `ants trail map`, with the open findings of
  each ant's last dream.

## Patterns

- **Pipeline by default.** `pipeline(items, stage1, stage2)` lets a fast item reach its second stage while a slow one
  is still in its first. Use `parallel` as a barrier only when the next stage needs every result, as a synthesis or a
  deduplication does.
- **Adversarial verify.** Give each finding to a skeptic step that tries to refute it, on a different ant (or
  capability) than the one that made the finding: no ant grades its own work. Keep only what survives, and report what
  could not be verified apart from what was refuted.
- **Loop until dry.** Repeat discovery, telling each round what is already known, until a round finds nothing new;
  cap the rounds, and log when the cap stops a search that still found something.
- **No silent caps.** When the script trims its input (to fit the step limit, say), `log()` what it skipped and why;
  return unverified or failed items rather than dropping them.
- **Schemas for structured results.** Pass `schema=` whenever the script reads fields of a reply. Keep schemas small,
  with `required` fields; a reply that does not match is asked for again. Only `type`, `properties`, `required`,
  `items`, `enum` and `additionalProperties: false` are checked: any other keyword (`minItems`, `pattern`, `format`,
  `oneOf`, …) passes unchecked, so check such constraints in the script.
- **Self-contained prompts.** Each step starts a fresh thread with no context: name the repository, branch, file,
  question and the shape of the answer in the prompt itself, and pass earlier results into it as text.
- **Handle a step's error.** Wrap a step in `try`/`except RuntimeError` when the run can go on without it; let it
  raise when nothing after it makes sense.
- **Hand on, or take a detour.** `goto()` hands the run on for good, to another trail or to a later waypoint of its
  own, naming the `outcome` and `reason` the route shows; `fork()` hands it on to wherever its navigator chooses, at a
  declared outcome; `trail()` takes a detour that comes back with a result. Set `"route_changes": "off"` in a trail's
  meta when the ants answering its steps must not change its route with `change_route`. Keep a shared verifier or approval in a small trail of
  its own, for any trail to call.
- **Describe places for strangers.** A place's description, what it takes and its outcomes are what an ant choosing
  the next place reads: say what the place does and what each outcome means, not how the code does it, and where an
  outcome usually goes (`the code misbehaves: fix takes it`).
- **Fork where the map should decide.** `goto()` where the code knows the next place; `fork()` at a declared outcome
  where several places could follow and what earlier runs taught should choose, such as a classification or a failure
  whose cause varies. Name the `outcome` on a `goto()` too: the route and the map record it.
- **Freehand first, script later.** A step whose shape is not settled yet can be a freehand place its navigator works
  in its own turns; once runs take it often with good outcomes, a dream offers to script it.
- **Loops inside one waypoint.** A run enters a waypoint once: a fix-and-review loop is a `for` loop in one waypoint,
  under a round cap, not gotos back and forth.
- **Carry the state.** A goto's `state` is all the next leg knows: pass on the repository, the item and the earlier
  results it needs.
- **Stable tip keys.** Key each kind of step (`tips="review"`, `tips="verify"`), so every run's steps of that kind
  share what earlier ones learnt ([Tips](#tips)).
- **Budget the steps.** Count the steps the input implies (files × steps per file) against the step limit before
  starting a large run; a run needing more takes a higher limit.

## Examples

Each example is a complete trail in a file of `examples/` beside this one, with the args the repository's tests run it
with: read the one whose shape fits the work before writing a trail like it, not all of them. A `goto()` or `trail()`
of an example leads to the example of that name, as it would to a saved trail; at a fork or a freehand place, the
tests' navigator goes where the outcome's meaning says, as a navigator following it would.

| Example | Trails | Shows |
|---|---|---|
| [Review every changed file, with adversarial verify](examples/review-changes.md) | `review-changes` | a pipeline over many items, each finding verified by a second ant as soon as its item is reviewed; tip keys shared across steps |
| [Research a question across sources, then synthesize](examples/research.md) | `research` | `parallel` as a barrier: every source searched on its own, one synthesis over all the notes |
| [Loop until dry](examples/find-until-dry.md) | `find-until-dry` | a discovery loop that ends when a round brings nothing new, under a round cap |
| [Ask the owner before acting](examples/plan-and-apply.md) | `plan-and-apply` | a note on the run's thread, `human()` for approval, then a step that carries the plan in its prompt |
| [Triage an issue, through a fix and back: a small map](examples/triage-and-fix.md) | `triage`, `fix` | a fork with outcomes, a freehand place, a `goto()` into another trail and back at a waypoint, a review loop inside one place |
| [Review with a security detour](examples/review-and-security-audit.md) | `review`, `security-audit` | a detour through a second trail that rejoins at a waypoint, calling the shared `verify` as a child run |
| [A shared verifier](examples/verify.md) | `verify` | a one-step trail other trails call with `trail()` |
| [Upgrade a dependency](examples/upgrade.md) | `upgrade`, `license-review` | waypoints skipped when a step is not needed, and a child trail asking the run's owner |
| [Handle an incident](examples/incident-and-rollback.md) | `incident`, `rollback` | a `goto()` to a trail that asks a human before acting and rejoins at a waypoint |
| [A loop the run refuses](examples/hotfix.md) | `hotfix` | a `goto()` back to a waypoint entered before, refused by the run, and what to do instead |

## Running a trail

A human starts a run with `ants trail run`, which shows what the run may spend before it starts and takes the limit
flags `--steps`, `--at-once`, `--turns`, `--wall`, `--explore` and `--autopilot`; an ant starts one with the `run_trail`
MCP tool, from a saved trail's `name`, a `script` of its own or a `goal` ([Navigating](#navigating)), on its current
thread, getting the run's id at once or, with `wait`, its
result; a `[[schedule]]` entry with `trail =` (and `args =`, a table) starts a saved trail on its `ant` at each firing
(with `goal =`, a run for the goal),
and a `[[webhook]]` entry with `trail =` at each event, the event's text in `args["text"]`. `run_trail`'s `limits`
(`{"steps", "at_once", "turns", "wall", "explore", "autopilot"}`) and a schedule's or webhook's `limits` table set the
same limits as those flags. `trail_status` tells how a run the ant conducts stands (state, steps and turns spent of its limits, the
steps it waits on, the turn it waits on its navigator for, the result), and `stop_trail` stops one, which only a human resumes. `find_trails` finds saved
trails for a task by their ratings, and `rate_trail` rates a run once it ends ([Finding and
rating](#finding-and-rating)). Saved trails are colony-wide:
humans put and remove any, and an ant puts and removes its own with `save_trail` and `remove_trail` ([Saving](#saving));
a conductor's daemon also reads `~/.ants/trails/<name>.py` on its machine, the colony's
trail winning a name both have. A run started on a thread a webhook or schedule started, or on the thread of an
attempt, live or ended, at a task of untrusted origin, runs only saved trails, its steps narrowed to read-only tools. `ants trail runs`, `show`, `stop` and `resume` manage runs, and an admin's `ants ant
stop-trail` and `resume-trail` stop and resume one by admin order, which waits for a conductor's daemon while it is
away; see the repository's `docs/trails.md`.
