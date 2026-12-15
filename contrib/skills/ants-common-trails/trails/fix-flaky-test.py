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
