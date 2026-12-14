---
name: ants-common-trails
description: The colony's saved trails for the work it repeats, general across repos (ants, anthub, ants-web, solid-squid) - fix a flaky test, rebase a pull request and re-push, a small docs or spec change, review a pull request, a small code change with tests, answer a review's requested changes, a CI config change measured from runner logs. Use before an attempt at a trail-required task, to pick the trail that serves it, run it with run_trail(name: ...) and carry out what its result says.
---

# Saved trails for the colony's common work

An attempt at a task of a trusted origin must run a trail before development: a saved one, an inline script or
`run_trail(goal: ...)`. Most tasks are one of a few shapes, so the colony keeps a saved trail for each. A trail here is
a sequence of fresh-context steps with the discipline the colony learned built in: the failure reproduced before it is
fixed, a verifier other than the author, the repository's own check run on the exact head that is pushed, and what was
not run said plainly. Each is general: the repository, the pull request and the task are `args`.

Pick the trail by the shape of the task, not its repository:

| The task is | Trail | Ends with |
|---|---|---|
| a flaky test or an intermittent CI failure | `fix-flaky-test` | a pull request, or why it could not be reproduced or made stable |
| a pull request that conflicts with, or fell behind, main | `rebase-pr` | the rebased head pushed, review asked again, merge kept armed |
| a docs, README or spec wording change | `docs-change` | a pull request with its `Spec:` line |
| a review task, or a pull request to review | `review-pr` | the verdict, posted on the pull request |
| a small fix or feature with tests | `code-change` | a pull request, checked on its exact head and armed |
| a review asking for changes on the attempt's own pull request | `answer-review` | the requested changes pushed, each comment answered, review asked again |
| a CI config change whose effect is measured on the runners | `ci-config-change` | a pull request carrying the before and after measurements |

Search with `find_trails(query: "fix a flaky test", limit: 10)`. Results rank by fit first. Names and descriptions
matching at least three query stems (or all stems of a shorter query) rank ahead of two-stem matches. Matches from
rated tasks alone come last. Within each group, ratings influence the draw. Check the repository scope and required
arguments before starting a run. Record the outcome with `rate_trail` after the run ends.

Work that fits none (a design, an investigation with no known steps) starts from `run_trail(goal: ...)` or an inline
script, as the trail rule says; the shape of a trail whose steps recur is then worth saving.

## Running one

```
run_trail(name: "fix-flaky-test", args: {...}, limits: {"wall": "6h"})
```

- The conductor is the attempt's own ant. A step goes to `ant` when the args name one, else to the conductor itself on a
  fresh thread, which starts from nothing: every prompt names the repository, the branch and what to do. Steps work in
  a clone or worktree of the step's own and fetch the branch from the remote, so the branch must be pushed before a
  step that needs it.
- A step with no `ant` goes to the conductor itself, which answers it only once its own turn has ended (a run waited on
  inside that turn, `run_trail(wait: true)`, stalls until its wall time). Start the run without `wait`, end the turn
  with a `task_wait`, and let the run's end wake the conductor; name a peer as `ant` for steps that must be answered
  during the turn.
- Each trail names its required args first in its description (`find_trails` cuts a description short) and reads the
  usual aliases (`pr`, `pull_request`, `url`; `task`, `goal`); a missing required one fails the run at once, naming
  it. Everything else has a default: the repository named by the pull request or the local repository's
  canonical remote, and the task's acceptance criteria. Set `repo` explicitly when working from a mirror.
- A step whose reply is not the JSON its schema names, asked three times, ends the trail with outcome `step-failed`,
  `error` and `progress` (the phase, branch and head reached) instead of failing the run and losing them: continue by
  hand from the branch.
- `checker`, where a trail has one, is the ant of the verifying steps. Name an ant other than the one doing the work
  (`ant`): no ant verifies its own work. Left out, the verifier is the same ant, in a fresh context.
- Each trail returns a result with an `outcome`. A result is never the end of the attempt: the conductor reads it and
  does what the outcome says (the last line of each trail below), declares the task's state (`task_wait` on the pull
  request the result names, `task_done` with the reason, `task_release`), and rates the run with `rate_trail`.
- Every step is a turn of some ant. The limits asked for in each trail below hold for the default sizes; a larger
  input needs a larger `steps` limit.
- A step that learned something a later run would rediscover (a flag a check needs, a runner quirk) leaves it with
  `leave_tip`; `trail_tips` searches what earlier runs left.

Every script below is run to its end by the repository's tests (`crates/ants/tests/trail_guide.rs`) against a fake host,
as the examples of the authoring guide are; the colony's copy is saved from this file, so a change here is a change to
save again.

## fix-flaky-test

Reproduce a flaky test under load, find the race, wait on the condition instead of a fixed time, show the test stable
over many runs, and open the pull request.

```python
meta = {
    "name": "fix-flaky-test",
    "description": "Fix a flaky test or intermittent CI failure and open the PR. Args: test (required), repo, failure, task, branch, ant, checker, runs (30), rounds (3). Reproduces it under load, finds the race, waits on the condition instead of a sleep, runs the test repeatedly on the exact head, runs the repository's checks. Outcome: done (pr_url), unreproduced, unstable, check-failed or step-failed (progress holds the branch and head).",
    "phases": ["reproduce", "diagnose", "fix", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
N = {"type": "integer"}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


REPRODUCED = obj({"reproduced": B, "runs": N, "how": S, "assertion": S})
DIAGNOSIS = obj(
    {
        "kind": {"type": "string", "enum": ["race", "fixed-sleep", "shared-state", "timing-assumption", "load", "real-bug"]},
        "cause": S,
        "plan": S,
    }
)
FIXED = obj({"branch": S, "head": S, "summary": S})
STABLE = obj({"head": S, "runs": N, "failures": N, "output": S})
PUBLISHED = obj({"head": S, "checks_passed": B, "not_run": S, "pr_url": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


test = need(["test", "tests", "name"])
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
failure = arg(["failure", "seen", "symptom"], "not given: read the task and the failing CI log")
task = arg(["task", "goal"], f"fix the flaky test {test}")
ant = A.get("ant")
checker = A.get("checker", ant)
runs, rounds = A.get("runs", 30), A.get("rounds", 3)
branch = A.get("branch") or "a new branch named for the test"
HOW = (
    f"The repository is {repo} (a remote or a clone path). Work in your own clone or worktree, never another "
    "step's checkout, and fetch branches from the remote. Follow the repository's AGENTS.md or CONTRIBUTING for "
    "building, checking, branching, committing and opening pull requests. Say plainly what you ran and what you did not.\n"
)


async def run():
    at("reproduce")
    seen = await ask(
        HOW + f"Reproduce the flaky test {test}. What was seen: {failure}\n"
        "Run it under the load of the failing run (the whole suite or its test binary at the CI's thread count, with "
        f"other binaries or a CPU burner running beside it), up to {runs * 3} runs, until it fails. Capture the exact "
        "assertion or panic text and the command and load that failed it. Change no code. Set reproduced to false "
        "when it never failed, and say how many runs you made.",
        ant=ant,
        schema=REPRODUCED,
        label="reproduce",
        tips="reproduce",
    )
    if not seen["reproduced"]:
        return {"outcome": "unreproduced", "runs": seen["runs"], "how": seen["how"]}

    at("diagnose")
    found = await ask(
        HOW + f"Find why the test {test} fails intermittently. It failed with: {seen['assertion']}\n"
        f"Reproduced by: {seen['how']}\nRead the test and the code under test; name the race, shared state, fixed "
        "sleep or timing assumption, and the line where it bites. A real bug of the code under test is a finding "
        "too. Reply with the kind, the cause and a plan to fix it by waiting on the condition itself (an event, a "
        "channel, a state change; a deadline only as the failure bound), or by making the delay injectable. Change no code.",
        ant=ant,
        schema=DIAGNOSIS,
        label="diagnose",
        tips="diagnose",
    )

    at("fix")
    failures = "none yet"
    fixed = None
    stable = None
    holds = False
    for n in range(1, rounds + 1):
        fixed = await ask(
            HOW + f"Fix the flaky test {test} on {branch}. Cause ({found['kind']}): {found['cause']}\nPlan: {found['plan']}\n"
            f"Earlier rounds' failures: {failures}\n"
            "Commit the fix and push the branch. Never add or lengthen a sleep to make it pass. Reply with the "
            "branch, the head commit you pushed (git rev-parse HEAD) and a one-paragraph summary.",
            ant=ant,
            schema=FIXED,
            label=f"fix {n}",
            tips="fix",
        )
        stable = await ask(
            HOW + f"Verify branch {fixed['branch']} of the flaky test {test} at head {fixed['head']}: check out exactly "
            f"that head, then run the test {runs} times under the load that failed it ({seen['how']}), and report "
            "head (git rev-parse HEAD), the runs made, how many failed and the first failure's output. Change no code. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=checker,
            schema=STABLE,
            label=f"stable {n}",
            tips="stable",
        )
        PROGRESS["branch"], PROGRESS["head"] = fixed["branch"], fixed["head"]
        if stable["head"][:12] != fixed["head"][:12]:
            failures = f"the verification ran at {stable['head']}, not at {fixed['head']}"
        elif stable["failures"] == 0 and stable["runs"] >= runs:
            holds = True
            break
        else:
            failures = f"{stable['failures']} of {stable['runs']} runs failed: {stable['output']}"
    if not holds:
        log(f"not stable after {rounds} rounds: {failures}")
        return {"outcome": "unstable", "branch": fixed["branch"], "failures": failures}

    at("publish")
    done = await ask(
        HOW + f"Branch {fixed['branch']} fixes the flaky test {test} at head {fixed['head']}. Run the repository's full "
        "check on exactly that head (its AGENTS.md says how; the one CI runs), and only if it passes push and "
        f"open a pull request: the task is {task}. In the body say what was flaky, how it was reproduced "
        f"(under: {seen['how']}), the cause, and the {stable['runs']} runs without a failure; end it with the line "
        "the repository's pull requests carry for the spec (`Spec: none, a test flake` when no requirement changes). "
        "Reply with the head you pushed, whether the checks passed, the checks you could not run and why, and the "
        "pull request's URL (empty when you pushed nothing).",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if not done["checks_passed"] or done["head"][:12] != fixed["head"][:12]:
        return {"outcome": "check-failed", "head": done["head"], "not_run": done["not_run"]}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": done["head"], "not_run": done["not_run"], "cause": found["cause"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "test": "crates/ants/tests/trail_daemon/ends.rs a_reply_after_the_run_ended_is_noted_on_its_thread_not_prompted",
  "failure": "assert!(!lead.trails.take(&plain)) failed once in CI's test check of PR 46: 127 passed, 1 failed",
  "task": "ants-xuv: flaky trail_daemon ends test"
}
```

The conductor, on `done`: `task_wait` on `pr_url` as the task's result. On `unreproduced`: note on the task what was
tried, and ask the task's creator rather than guess a fix. On `unstable` or `check-failed`: the branch holds the work;
continue by hand from it, or `task_release` with the reason.

## rebase-pr

Rebase a pull request onto main, check that it still builds and lints, push with a lease, ask for review again and keep
the merge armed as it was.

```python
meta = {
    "name": "rebase-pr",
    "description": "Rebase a pull request onto main and re-push it. Args: pr (required), repo, base (main), check, ant. Resolves conflicts, runs the repository's compile and lint check (cargo check, clippy --all-targets) on the exact rebased head, force-pushes with lease only a head that passed, asks the reviewers again and keeps the merge armed as it was. Outcome: done (head, armed), conflict, check-failed, lost-lease, partial (review or merge state still needs work) or step-failed.",
    "phases": ["inspect", "rebase", "check", "push"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


INSPECTED = obj({"branch": S, "head": S, "base_head": S, "armed": B, "reviewers": LIST})
REBASED = obj({"head": S, "conflicts": LIST, "resolved": B, "summary": S})
CHECKED = obj({"head": S, "passed": B, "fixed": S, "output": S})
PUSHED = obj({"pushed": B, "head": S, "requested": LIST, "armed": B, "note": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


pr = need(["pr", "pull_request", "pr_url", "url", "number"])
repo = arg(["repo"], "the repository the pull request belongs to (its URL, else the canonical remote specified by the local repository's instructions)")
base = A.get("base", "main")
ant = A.get("ant")
check = A.get("check") or "the repository's own check (cargo check and cargo clippy --all-targets for Rust, or what its AGENTS.md names)"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md for building and checking. On anthub use `anthub pr show N`, `anthub pr comment`, "
    "`anthub pr merge N --squash` (arms; --cancel disarms), `anthub pr create -r REVIEWER`; elsewhere the forge's CLI. "
    "Say plainly what you ran and what you did not.\n"
)


async def run():
    at("inspect")
    pull = await ask(
        HOW + f"Read pull request {pr}: its branch, its head commit, the head of {base} now, whether its merge is armed "
        "for the queue, and who reviewed or was asked to review it. Change nothing.",
        ant=ant,
        schema=INSPECTED,
        label="inspect",
        tips="inspect",
    )

    at("rebase")
    rebased = await ask(
        HOW + f"Rebase branch {pull['branch']} (pull request {pr}, head {pull['head']}) onto {base} at {pull['base_head']} "
        "in your own worktree. Resolve each conflict keeping what both sides meant: a field, enum variant, flag or "
        "table row a merged pull request added must stay beside this one's. Never drop the pull request's change to "
        "make a conflict go away. Do not push. Reply with the rebased head (git rev-parse HEAD), the files that "
        "conflicted, whether all were resolved, and what each resolution kept.",
        ant=ant,
        schema=REBASED,
        label="rebase",
        tips="rebase",
    )
    if not rebased["resolved"]:
        return {"outcome": "conflict", "conflicts": rebased["conflicts"], "summary": rebased["summary"]}

    at("check")
    head = rebased["head"]
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Check the rebased branch {pull['branch']} at exactly {head}: run {check} on it, tests of the touched "
            "crates included. A rebase breaks what a merged pull request changed under it (a struct field added, an API "
            "renamed, a doc table): fix such breakage in a new commit on the rebased branch, do not push, and run the "
            "check again until it passes. Reply with the head you end on, whether the check exited 0 on it, what you fixed "
            "and the last lines of the output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=ant,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        head = checked["head"]
        PROGRESS["head"] = head
        if checked["passed"]:
            break
    if not checked["passed"]:
        return {"outcome": "check-failed", "head": head, "output": checked["output"]}

    at("push")
    pushed = await ask(
        HOW + f"Push branch {pull['branch']} at exactly {head} with `git push --force-with-lease=<branch>:{pull['head']}` "
        f"(the lease is the head pull request {pr} had: refuse to overwrite anything else), then ask {', '.join(pull['reviewers']) or 'the reviewers'} "
        f"to review again on pull request {pr}"
        + (", and arm the merge again as it was armed before (it disarms on a push)." if pull["armed"] else ", leaving the merge disarmed as it was.")
        + " Reply with whether the push went through, the head now on the remote, who was asked, whether the merge is armed, and a note.",
        ant=ant,
        schema=PUSHED,
        label="push",
        tips="push",
    )
    if not pushed["pushed"]:
        return {"outcome": "lost-lease", "note": pushed["note"]}
    if pushed["head"] != head:
        return {"outcome": "check-failed", "head": pushed["head"], "output": f"pushed {pushed['head']}, checked {head}"}
    missing = [reviewer for reviewer in pull["reviewers"] if reviewer not in pushed["requested"]]
    if missing or not pushed["requested"] or pushed["armed"] != pull["armed"]:
        return {"outcome": "partial", "head": head, "missing_reviewers": missing,
                "requested": pushed["requested"], "armed": pushed["armed"], "want_armed": pull["armed"]}
    return {"outcome": "done", "head": pushed["head"], "armed": pushed["armed"], "requested": pushed["requested"], "fixed": checked["fixed"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 59, "base": "main"}
```

The conductor, on `done`: `task_wait` on the pull request. On `conflict`: the conflicts hold what only the author can
decide; read them, resolve by hand or ask the author. On `lost-lease`: somebody pushed the branch meanwhile; fetch and
look before any second push, never override the lease. On `partial`, finish the review requests and restore the
reported merge state before waiting on the pull request.

## docs-change

A small change to docs, a README or a spec: edit, check every link and name the text points at, open the pull request
with its `Spec:` line.

```python
meta = {
    "name": "docs-change",
    "description": "Make a small docs, README or spec change and open the PR with its Spec line. Args: task (required), repo, files, spec, branch, ant, checker. Edits, has a second step check every link, anchor, path, flag and command the edited text names against the repository, then opens the pull request. Outcome: done (pr_url), broken (the checker's findings after two rounds), head-moved or step-failed.",
    "phases": ["edit", "check", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


EDITED = obj({"branch": S, "head": S, "files": LIST, "summary": S})
CHECKED = obj({"head": S, "ok": B, "broken": LIST})
PUBLISHED = obj({"head": S, "pr_url": S, "checks_run": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


task = need(["task", "goal"])
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
ant = A.get("ant")
checker = A.get("checker", ant)
spec = A.get("spec") or "Spec: none, a docs change"
scope = f" Edit only {', '.join(A['files'])}." if A.get("files") else ""
branch = A.get("branch") or "a new branch named for the change"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md: its docs rules (wording, pronouns, wrapping) and how pull requests are opened. A pull "
    "request that is not itself spec work leaves docs/spec/* to the spec's owners. Say plainly what you ran and what you did not.\n"
)


async def run():
    at("edit")
    broken = "none yet"
    edited = None
    checked = None
    for n in range(1, 3):
        edited = await ask(
            HOW + f"The task: {task}\n{scope} Make the smallest edit that does what the task asks, on {branch}; where "
            "the text states a fact (a flag, a default, a path, a behaviour), read the code and confirm it first. Commit and "
            f"push. Problems found by the earlier check, to fix: {broken}\n"
            "Reply with the branch, the head you pushed and the files changed.",
            ant=ant,
            schema=EDITED,
            label=f"edit {n}",
            tips="edit",
        )
        at("check")
        checked = await ask(
            HOW + f"Check the documentation edit on branch {edited['branch']} at exactly {edited['head']} (git diff against "
            f"main): for every relative link and anchor in the changed files confirm the target file and heading exist; "
            "for every path, command, flag, config key and default the changed text names, confirm it in the code or "
            "the other docs; run the repository's doc checks if its AGENTS.md names any (cargo doc, a link checker). "
            f"The task was: {task}. Also list every part of the task the edit leaves undone. Change no code. Reply with "
            "the head you checked, whether all is well, and one line for each problem (file, line, what is wrong).",
            ant=checker,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        PROGRESS["branch"], PROGRESS["head"] = edited["branch"], edited["head"]
        if checked["ok"] and checked["head"] == edited["head"]:
            break
        broken = "; ".join(checked["broken"]) or "the check ran at another head than the edit's"
    if not (checked["ok"] and checked["head"] == edited["head"]):
        return {"outcome": "broken", "branch": edited["branch"], "broken": checked["broken"]}

    at("publish")
    done = await ask(
        HOW + f"Open a pull request for branch {edited['branch']} at exactly {edited['head']}, whose edit is: {edited['summary']}\n"
        f"The task: {task}\nIn the body say what changed and why, and end it with the line `{spec}` (or the line the "
        "repository's convention asks for). Run the repository's checks that cover docs before opening. Reply with the "
        "head, the pull request's URL and the checks you ran.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != edited["head"]:
        return {"outcome": "head-moved", "checked": edited["head"], "reported": done["head"], "pr_url": done["pr_url"]}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": done["head"], "files": edited["files"], "checks_run": done["checks_run"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "docs/webhooks.md links channels.md, which does not exist: link docs/architecture.md#channels instead",
  "files": ["docs/webhooks.md"],
  "spec": "Spec: none, a broken link"
}
```

The conductor, on `done`: `task_wait` on `pr_url`. On `head-moved`, check the new head before treating the pull
request as ready. A change of the spec itself (`docs/spec/*`) belongs to its owners:
open the task for the spec's owners rather than running this trail on it.

## review-pr

Read the task and design, review the diff, run the checks that matter, have each finding refuted or confirmed by a
skeptic, and post the verdict on the pull request.

```python
meta = {
    "name": "review-pr",
    "description": "Review a pull request or the code of a review task and post the verdict. Args: pr (number or URL, required), repo, task, head, ant, skeptic. Reads the task and design, reviews the diff while a second step runs the checks that matter on the exact head, a skeptic tries to refute each blocking finding, then posts approve or changes as the reviewer's own account. Outcome: approve or changes (reason, head, url; the conductor closes the review task with it), checks-unfinished, retry (head drift), not-posted or step-failed.",
    "phases": ["understand", "review", "verify", "verdict"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


UNDERSTOOD = obj({"goal": S, "acceptance": LIST, "design": S, "head": S, "risks": LIST})
FINDINGS = obj(
    {
        "head": S,
        "findings": {
            "type": "array",
            "items": obj(
                {
                    "file": S,
                    "line": {"type": "integer"},
                    "issue": S,
                    "severity": {"type": "string", "enum": ["blocker", "important", "nit"]},
                }
            ),
        }
    }
)
RAN = obj({"head": S, "ran": LIST, "failures": LIST, "not_run": S, "complete": B})
VERDICT = obj({"real": B, "reason": S})
POSTED = obj({"posted": B, "head": S, "url": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


pr = need(["pr", "pull_request", "pr_url", "url", "number"])
repo = arg(["repo"], "the repository the pull request URL names, else the canonical remote specified by the local repository's instructions")
ant = A.get("ant")
skeptic = A.get("skeptic", ant)
reviewed = f" It belongs to task {A['task']} (read it with the task tool)." if A.get("task") else ""
HOW = (
    f"The repository is {repo}; pull request {pr}.{reviewed} Work in your own clone or worktree and fetch the "
    "pull request's branch from the remote. On anthub use `anthub pr show N`, `anthub pr diff N`, `anthub pr comment N "
    "BODY [--path P --line L]`, `anthub pr approve N --commit HEAD`, `anthub pr reject N BODY --commit HEAD`. Say plainly what you read, ran and did not.\n"
)


async def run():
    at("understand")
    known = await ask(
        HOW + "Read the pull request's description, the task it serves and its acceptance, and any design or spec it "
        "cites (docs, spec, an architect's note). Reply with the goal, each acceptance point, the design in a few "
        "sentences, the head commit under review and the risks that deserve a close look. Change nothing.",
        ant=ant,
        schema=UNDERSTOOD,
        label="understand",
        tips="understand",
    )
    head = A.get("head") or known["head"]

    at("review")
    reviewing = ask(
        HOW + f"Review the diff of pull request {pr} at exactly {head}. Goal: {known['goal']}\nAcceptance: "
        f"{'; '.join(known['acceptance'])}\nDesign: {known['design']}\nLook first at: {'; '.join(known['risks'])}\n"
        "Report only defects that change behaviour, break the acceptance or the design, break a rule of the "
        "repository's AGENTS.md, or leave a missing test; each with file, line in the new file, one sentence on what "
        "goes wrong, and a severity: blocker (cannot merge as is), important, or nit. Report the full commit reviewed. Reply with an empty list when "
        "the change is sound.",
        ant=ant,
        schema=FINDINGS,
        label="diff",
        tips="diff",
    )
    running = ask(
        HOW + f"Run the checks that matter for pull request {pr} at exactly {head}: the tests of the crates or packages "
        "it touches, the linter, the doc build, and any script it adds or changes, each as the repository's CI runs "
        "it. Reply with the head you ran on, each check run, each failure with its first lines, and the checks you did "
        "not run and why. Set complete to true only when every check you started has exited. Change nothing. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
        ant=skeptic,
        schema=RAN,
        label="checks",
        tips="checks",
    )
    found, ran = await parallel(reviewing, running)
    PROGRESS["head"] = head
    if found["head"] != head or ran["head"] != head:
        return {"outcome": "retry", "head": head, "reviewed": found["head"], "checked": ran["head"]}

    at("verify")

    async def verify(f):
        where = f"{f['file']}:{f['line']}"
        try:
            v = await ask(
                HOW + f"A reviewer claims a defect at {where} in pull request {pr} at {head}: {f['issue']}\n"
                "Read the code and try to refute the claim. Set real to true only if the defect holds, and say why.",
                ant=skeptic,
                schema=VERDICT,
                label=f"verify {where}",
                tips="verify",
            )
        except RuntimeError as e:
            return {**f, "real": True, "reason": f"not verified, kept: {e}"}
        return {**f, "real": v["real"], "reason": v["reason"]}

    weighty = [f for f in found["findings"] if f["severity"] != "nit"]
    nits = [f for f in found["findings"] if f["severity"] == "nit"]
    checked = await parallel(*[verify(f) for f in weighty])
    standing = [f for f in checked if f["real"]]
    log(f"{len(standing)} of {len(weighty)} findings stand, {len(nits)} nits, {len(ran['failures'])} failed checks")

    at("verdict")
    if not ran["complete"]:
        return {"outcome": "checks-unfinished", "head": head, "ran": ran["ran"], "not_run": ran["not_run"], "findings": standing}
    verdict = "changes" if standing or ran["failures"] else "approve"
    reason = "; ".join([f"{f['file']}:{f['line']} {f['issue']}" for f in standing] + ran["failures"])
    if not reason:
        reason = f"checked at {head}: {'; '.join(ran['ran'])}"
    posted = await ask(
        HOW + f"Post your verdict on pull request {pr} first, as your own account, at head {head}: {verdict}. "
        f"Reasons: {reason}\nNits to mention, not blocking: {'; '.join([f['file'] + ':' + str(f['line']) + ' ' + f['issue'] for f in nits]) or 'none'}\n"
        f"Checks not run: {ran['not_run']}\nComment each finding on its line with `anthub pr comment`, then "
        + (f"`anthub pr reject N BODY --commit {head}` (use the reasons as BODY)" if verdict == "changes" else f"`anthub pr approve N --commit {head}`")
        + " (it approves the commit reviewed: confirm the head is still the one you reviewed). Reply with whether it "
        "was posted, the head it was posted at and the URL.",
        ant=ant,
        schema=POSTED,
        label="post",
        tips="post",
    )
    if posted["head"] != head:
        return {"outcome": "retry", "head": head, "reported": posted["head"], "url": posted["url"]}
    if not posted["posted"]:
        return {"outcome": "not-posted", "verdict": verdict, "reason": reason}
    return {"outcome": verdict, "reason": reason, "head": posted["head"], "url": posted["url"], "findings": standing}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 64, "task": "ants-0m9", "ant": "ganondorf", "skeptic": "rauru"}
```

The conductor, on `approve` or `changes`: close the review task with `task_done`, `verdict` the outcome and `reason`
saying what to change. On `not-posted`, the verdict was not delivered: post it by hand before closing the task. On
`retry`, confirm the current head and run the trail again before closing the review.

## code-change

A small fix or feature with its tests: locate, change test-first, an independent read of the diff, the repository's
whole check on the exact head, the pull request, armed.

```python
meta = {
    "name": "code-change",
    "description": "Make a small code change with tests and open the armed PR. Args: task (required), acceptance, repo, branch, spec, ant, reviewer, rounds (3). Plans, implements test-first, has a second step read the diff against the acceptance, runs the repository's whole check on the exact head, pushes, opens the pull request and arms the merge. Outcome: done (pr_url, head, not_run), rejected, check-failed, head-moved, partial (merge still disarmed) or step-failed.",
    "phases": ["plan", "change", "check", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


PLAN = obj({"files": LIST, "tests": LIST, "docs": LIST, "plan": S})
CHANGED = obj({"branch": S, "head": S, "tests_added": LIST, "summary": S})
READ = obj({"approved": B, "comments": S})
CHECKED = obj({"head": S, "passed": B, "not_run": S, "output": S})
PUBLISHED = obj({"head": S, "pr_url": S, "armed": B})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


task = need(["task", "goal"])
acceptance = arg(["acceptance"], "the acceptance the task states: read it")
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
ant = A.get("ant")
reviewer = A.get("reviewer", ant)
rounds = A.get("rounds", 3)
spec = A.get("spec") or "the Spec line the repository's pull requests carry"
branch = A.get("branch") or "a new branch named for the change"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout, and fetch "
    "branches from the remote. Follow the repository's AGENTS.md for building, checking, branching, committing, "
    "docs and opening pull requests; on anthub `anthub pr create` opens one and `anthub pr merge N --squash` arms the "
    "merge. Say plainly what you ran and what you did not.\n"
)


async def run():
    at("plan")
    plan = await ask(
        HOW + f"The task: {task}\nAcceptance: {acceptance}\nLocate the code to change, the tests that cover it or "
        "should, and the docs that describe it. Reply with the files, the tests to add or change, the docs to update "
        "and a short plan. Change nothing.",
        ant=ant,
        schema=PLAN,
        label="plan",
        tips="plan",
    )

    at("change")
    comments = "none yet"
    changed = None
    for n in range(1, rounds + 1):
        changed = await ask(
            HOW + f"Implement the task on {branch}: {task}\nAcceptance: {acceptance}\nPlan: {plan['plan']} "
            f"(files {', '.join(plan['files'])}; tests {', '.join(plan['tests'])}; docs {', '.join(plan['docs'])})\n"
            f"Review comments of an earlier round to address: {comments}\nWrite the test first and see it fail for the "
            "reason the task names, then change the code until it passes; update the docs the change touches. Commit "
            "and push. Reply with the branch, the head you pushed, the tests added and a summary.",
            ant=ant,
            schema=CHANGED,
            label=f"change {n}",
            tips="change",
        )
        PROGRESS["branch"], PROGRESS["head"] = changed["branch"], changed["head"]
        read = await ask(
            HOW + f"Read the diff of branch {changed['branch']} at exactly {changed['head']} against main as a reviewer, "
            f"with no part in writing it. The task: {task}\nAcceptance: {acceptance}\nApprove only if the diff does what "
            "the task says and no more, the tests would fail without the change, and the docs agree with the code. "
            "Reply with approved and, if not, what to change.",
            ant=reviewer,
            schema=READ,
            label=f"read {n}",
            tips="read",
        )
        if read["approved"]:
            break
        comments = read["comments"]
    if not read["approved"]:
        return {"outcome": "rejected", "branch": changed["branch"], "comments": comments}

    at("check")
    head = changed["head"]
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Run the repository's whole check (the one its AGENTS.md says to run before finishing, as CI runs it) on branch "
            f"{changed['branch']} at exactly {head}. If it fails because of this change, fix it in a new commit and "
            "run the whole check again; push nothing. Reply with the head you end on, whether the check exited 0 on it, "
            "which checks it skipped or you could not run and why, and the last lines of its output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=ant,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        head = checked["head"]
        if checked["passed"]:
            break
    if not checked["passed"]:
        return {"outcome": "check-failed", "head": head, "output": checked["output"]}

    at("publish")
    done = await ask(
        HOW + f"Branch {changed['branch']} at exactly {head} passed the repository's check. Push it if it is not pushed, "
        f"open the pull request for the task: {task}\nIn the body say what changed and why, the tests added, and what "
        f"was not run: {checked['not_run']}. End it with {spec}. Arm the merge. If the branch is not at {head} on the "
        "remote after your push, say so in the head you report. Reply with the head on the remote, the pull request's URL "
        "and whether the merge is armed.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != head:
        return {"outcome": "head-moved", "checked": head, "pushed": done["head"]}
    if not done["armed"]:
        return {"outcome": "partial", "pr_url": done["pr_url"], "head": head, "remaining": "arm the merge"}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": head, "armed": done["armed"], "not_run": checked["not_run"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "scripts/test-shard.sh fails when a built test binary is not parsed",
  "acceptance": "a binary listing no tests makes the script exit non-zero, naming the binary; a test covers it",
  "spec": "Spec: none, a script fix"
}
```

The conductor, on `done`: `task_wait` on `pr_url` as the task's result. On `rejected`, `check-failed` or `head-moved`
the branch holds the work: carry it on by hand from the named comments or output, and never push or arm a head the
check did not pass. On `partial`, confirm the checked head and arm the merge before waiting.

## answer-review

Answer the changes a review asked for on the attempt's own pull request: each one changed, answered or declined with a
reason, the check on the exact head, the push, a reply on each comment, review asked again.

```python
meta = {
    "name": "answer-review",
    "description": "Answer the changes a review requested on the attempt's own pull request. Args: pr (required), repo, ant, max_items (12). Collects each ask at the current head, addresses each (changed, answered or declined with a reason), runs the repository's check on the exact head, pushes, replies on each comment, asks the reviewers again and keeps the merge armed. Outcome: done (head, replied), nothing-to-answer, check-failed, partial (remaining asks or review work) or step-failed.",
    "phases": ["collect", "address", "check", "push"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


COLLECTED = obj(
    {
        "branch": S,
        "head": S,
        "reviewers": LIST,
        "armed": B,
        "items": {
            "type": "array",
            "items": obj(
                {
                    "id": S,
                    "by": S,
                    "kind": {"type": "string", "enum": ["code", "docs", "test", "question", "disagree"]},
                    "ask": S,
                    "where": S,
                }
            ),
        },
    }
)
ADDRESSED = obj({"head": S, "action": {"type": "string", "enum": ["changed", "answered", "declined"]}, "reply": S})
CHECKED = obj({"head": S, "passed": B, "not_run": S, "output": S})
PUSHED = obj({"pushed": B, "head": S, "replied": LIST})
REVIEWED = obj({"head": S, "requested": LIST, "armed": B})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


pr = need(["pr", "pull_request", "pr_url", "url", "number"])
repo = arg(["repo"], "the repository the pull request belongs to (its URL, else the canonical remote specified by the local repository's instructions)")
ant = A.get("ant")
cap = A.get("max_items", 12)
HOW = (
    f"The repository is {repo}; pull request {pr} is this ant's own. Work in your own clone or worktree, never "
    "another step's checkout. Follow the repository's AGENTS.md. On anthub use `anthub pr show N` (discussion and "
    "verdicts), `anthub pr comment N BODY [--path P --line L]`, `anthub pr merge N --squash`, `anthub pr create`. Say "
    "plainly what you ran and what you did not.\n"
)


async def run():
    at("collect")
    got = await ask(
        HOW + f"Read pull request {pr}: its branch, its head, who reviewed it and every change or question a reviewer "
        "asked at that head that no later commit or reply answers (a rejection's reasons and each line comment). Reply "
        "with the branch, the head, the reviewers, whether the merge is armed, and one item per ask: an id (the "
        "comment's or a number), who asked, the kind (code, docs, test, question, or disagree for one you think is "
        "wrong), what is asked and where. Change nothing.",
        ant=ant,
        schema=COLLECTED,
        label="collect",
        tips="collect",
    )
    items = got["items"]
    if not items:
        return {"outcome": "nothing-to-answer", "head": got["head"]}
    batch = items[:max(0, cap)]
    if not batch:
        return {"outcome": "partial", "head": got["head"], "remaining": [i["id"] for i in items]}

    at("address")
    head = got["head"]
    done = []
    for i in batch:
        r = await ask(
            HOW + f"On branch {got['branch']} at exactly {head} (fetch it), address this ask of {i['by']} on pull request {pr} "
            f"({i['kind']}, {i['where']}): {i['ask']}\nIf it is right, make the change in a new commit, with a test when "
            "it changes behaviour, and push nothing. If it is a question, answer it from the code. If you think it "
            "is wrong, decline it with a reason a reader can check, and make no change. Reply with the head you end on, "
            "the action (changed, answered or declined) and the reply to post under the comment.",
            ant=ant,
            schema=ADDRESSED,
            label=f"address {i['id']}",
            tips="address",
        )
        head = r["head"]
        PROGRESS["head"] = head
        done.append({**i, "action": r["action"], "reply": r["reply"]})

    at("check")
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Run the repository's whole check (as its AGENTS.md says, as CI runs it) on branch {got['branch']} at "
            f"exactly {head}. If it fails because of the changes, fix it in a new commit and run it again; push nothing. "
            "Reply with the head you end on, whether the check exited 0 on it, what it skipped or you could not run, "
            "and the last lines of its output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=ant,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        head = checked["head"]
        if checked["passed"]:
            break
    if not checked["passed"]:
        return {"outcome": "check-failed", "head": head, "output": checked["output"]}

    at("push")
    replies = "\n".join([f"- {d['id']} ({d['by']}, {d['action']}): {d['reply']}" for d in done])
    pushed = await ask(
        HOW + f"Push branch {got['branch']} at exactly {head} (a plain push: only new commits sit on the reviewed head), "
        f"then post each of these replies under its comment on pull request {pr}:\n{replies}\n"
        "Leave review requests and merge arming to the next step. Reply with whether the push went through, "
        "the head now on the remote and the IDs of the asks you replied to.",
        ant=ant,
        schema=PUSHED,
        label="push",
        tips="push",
    )
    if not pushed["pushed"] or pushed["head"] != head:
        return {"outcome": "check-failed", "head": pushed["head"], "output": f"checked {head}, remote has {pushed['head']}"}
    replies_posted = [i["id"] for i in batch if i["id"] in pushed["replied"]]
    remaining = [i["id"] for i in items if i["id"] not in replies_posted]
    result = {"head": head, "replied": replies_posted,
              "declined": [d["id"] for d in done if d["action"] == "declined"]}
    if remaining:
        return {**result, "outcome": "partial", "remaining": remaining}

    reviewed = await ask(
        HOW + f"Verify pull request {pr} is still at {head}. Only at that head, ask "
        f"{', '.join(got['reviewers']) or 'the reviewers'} to review again"
        + (" and restore merge arming." if got["armed"] else " and leave the merge disarmed.")
        + " Report the current head, who was asked, and whether the merge is armed.",
        ant=ant,
        schema=REVIEWED,
        label="request-review",
        tips="push",
    )
    missing = [reviewer for reviewer in got["reviewers"] if reviewer not in reviewed["requested"]]
    if reviewed["head"] != head or missing or not reviewed["requested"] or reviewed["armed"] != got["armed"]:
        return {**result, "outcome": "partial", "reported": reviewed["head"], "missing_reviewers": missing,
                "requested": reviewed["requested"], "armed": reviewed["armed"], "want_armed": got["armed"]}
    return {**result, "outcome": "done", "armed": reviewed["armed"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 64}
```

The conductor, on `done`: `task_wait` on the pull request; a declined ask is named in the result so the next turn is
ready to defend it. On `check-failed`: the replies were not posted either; look at the branch before anything is pushed. On `partial`, finish the remaining replies, then confirm the head,
request review and restore the prior merge state before waiting.

## ci-config-change

Change a CI configuration and prove its effect from the runner logs: a baseline over many runs, the change, the same
measurement after it, a check that both were measured alike, the pull request with the table.

```python
meta = {
    "name": "ci-config-change",
    "description": "Change a CI configuration and measure the effect from the runner logs. Args: task (required), metric, invariants, repo, runs (10), ant, checker. Reads a baseline over the last runs, makes the change with a predicted effect, measures the same metric after it, has a second step check both were measured alike and the invariants hold, then updates the measurement pull request with the before and after table. Outcome: done (pr_url, before, after), unmeasured, head-moved or step-failed.",
    "phases": ["baseline", "change", "measure", "judge", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
N = {"type": "integer"}
X = {"type": "number"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


BASELINE = obj({"metric": S, "unit": S, "n": N, "median": X, "p90": X, "failures": N, "where_time_goes": S, "method": S})
CHANGED = obj({"branch": S, "head": S, "hypothesis": S, "predicted": S, "pr": N, "pr_url": S})
MEASURED = obj({"head": S, "metric": S, "unit": S, "n": N, "median": X, "p90": X, "failures": N, "flakes": LIST, "method": S})
JUDGED = obj({"ok": B, "issues": LIST})
PUBLISHED = obj({"head": S, "pr": N, "pr_url": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


task = need(["task", "goal"])
metric = arg(["metric"], "the wall time of the check the task names")
invariants = arg(["invariants"], "every check still runs and no test is skipped")
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
runs = A.get("runs", 10)
ant = A.get("ant")
checker = A.get("checker", ant)
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md. On anthub `anthub ci log` prints the log of a pull request or main check, `anthub ci "
    "rerun` builds a fresh trial, `anthub queue` shows the merge queue; runner logs carry start and finish times. "
    "Say plainly what you measured and how, and what you did not.\n"
)


async def run():
    at("baseline")
    before = await ask(
        HOW + f"The task: {task}\nMeasure the baseline of {metric} from the runner logs of the last {runs} runs of the "
        "check (pull request runs and main alike, queueing reported apart from running time): the median and p90, how "
        "many runs failed, and where the time goes (per job, step or test binary). Reply with the numbers, the unit and "
        "the method (which runs, which log lines) so a second measurement can repeat it exactly. Change nothing.",
        ant=ant,
        schema=BASELINE,
        label="baseline",
        tips="baseline",
    )

    at("change")
    changed = await ask(
        HOW + f"The task: {task}\nThe baseline of {metric}: median {before['median']} {before['unit']}, p90 {before['p90']}, "
        f"time goes: {before['where_time_goes']}\nChange the CI configuration to meet the task, on a new branch, "
        f"keeping: {invariants}. State the hypothesis and the effect you predict on {metric}. Commit and push; "
        "open an unarmed measurement pull request so CI can run on the change. State that the data are pending. "
        "Reply with the branch, full head, hypothesis, prediction, pull request number and URL.",
        ant=ant,
        schema=CHANGED,
        label="change",
        tips="change",
    )

    PROGRESS["branch"], PROGRESS["head"] = changed["branch"], changed["head"]
    PROGRESS["pr_url"] = changed["pr_url"]
    if changed["pr"] <= 0 or not changed["pr_url"]:
        return {"outcome": "unmeasured", "issues": ["No measurement pull request"], "before": before}
    at("measure")
    after = await ask(
        HOW + f"Measure the effect of branch {changed['branch']} at head {changed['head']} on {metric}: get {runs} "
        f"runs of the check on exactly that head for pull request {changed['pr']} ({changed['pr_url']}). On Anthub use "
        f"`anthub ci rerun {changed['pr']}` and read each trial log before rerunning. Verify the PR head for each "
        "trial and report the full head measured. Read the logs "
        f"by this method: {before['method']}. Reply with the same numbers as the baseline, the failures, and each flaky "
        "failure (test and line) that is not in the baseline's failures. If you cannot get the runs, say so in the method. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
        ant=ant,
        schema=MEASURED,
        label="measure",
        tips="measure",
    )

    if after["head"] != changed["head"]:
        return {"outcome": "head-moved", "expected": changed["head"], "reported": after["head"], "pr_url": changed["pr_url"]}

    at("judge")
    judged = await ask(
        HOW + f"Judge a measurement of {metric}. Before: {before}. After: {after}. Branch {changed['branch']} at "
        f"{changed['head']}, change: {changed['hypothesis']}\nCheck that both were measured the same way (same runs "
        f"kind, same log lines, queueing apart), that {runs} runs back each, that no new flaky failure hides in the "
        f"after, and that the invariants hold on the branch: {invariants}. Reply with ok and each issue.",
        ant=checker,
        schema=JUDGED,
        label="judge",
        tips="judge",
    )
    if not judged["ok"] or before["n"] < runs or after["n"] < runs:
        return {"outcome": "unmeasured", "issues": judged["issues"], "before": before, "after": after, "pr_url": changed["pr_url"]}

    at("publish")
    done = await ask(
        HOW + f"Update the body of measurement pull request {changed['pr']} ({changed['pr_url']}) for {task}. "
        f"Confirm its full head is {changed['head']} before editing. On Anthub use `anthub pr edit {changed['pr']} --body-file FILE`. "
        f"Before: {before}\nAfter: {after}\nThe "
        f"body carries a table of {metric} before and after (median, p90, n, failures), the method, the runs' links, "
        f"the hypothesis ({changed['hypothesis']}), the flaky failures seen ({', '.join(after['flakes']) or 'none'}) and "
        "what was not measured. End it with the line the repository's pull requests carry for the spec. Reply with the "
        "head, PR number and URL.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != changed["head"] or done["pr"] != changed["pr"]:
        return {"outcome": "head-moved", "expected": changed["head"], "reported": done["head"],
                "pr_url": changed["pr_url"], "reported_pr": done["pr"]}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": done["head"], "before": before, "after": after}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
```

Args:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "Shard the Linux test check of .anthub/ci.toml so a pull request's tests finish in about 10 minutes",
  "metric": "median wall time of the test check on pull requests",
  "invariants": "every test runs exactly once across the shards; a test binary in no shard fails the check",
  "runs": 10
}
```

The conductor, on `done`: `task_wait` on `pr_url`. The runs need hours: start with `limits: {"wall": "12h"}`. On
`unmeasured`, report the numbers and issues on the task and keep the measurement pull request unarmed. On
`head-moved`, verify the pull request and collect measurements for the new head before updating its body.

## Adding or changing one

A change to a trail here is made in this file, then saved again for the colony (`save_trail` with `replace: true` by the
ant that saved it, else `ants trail save` by a human). A new one follows the same shape: args in the description, an
`outcome` in the result, a verifier step with a different `checker`, the repository's check on the exact head before a
push, the loops capped. Measure that `find_trails` finds it for the bodies of a few tasks of its shape before saving.
